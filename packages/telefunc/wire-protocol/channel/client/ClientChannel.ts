export { ClientChannel, reportChannelError }
export type { ClientChannelOptions, ConnectionOptions, LossySend }

import type { ReceivedFrame } from './pairPublishes.js'
import type {
  ChannelAck,
  ClientChannel as ClientChannelType,
  ChannelCloseCallback,
  ChannelCloseOptions,
  ChannelCloseResult,
  ChannelData,
  ChannelListener,
  ChannelBinaryListener,
  Unsubscribe,
} from '../channel.js'
import {
  LOSSY_WITH_ACK_TEXT,
  neverOpened,
  serializeBoundedAbortReason,
  stringifyValue,
  unsubscribeOf,
  type AbortReason,
} from '../channel.js'
import type { TELEFUNC_SHIELDS } from '../../../node/shared/transformer/generateShield/shieldKey.js'
import { parse } from '@brillout/json-serializer/parse'
import { resolveClientConfig } from '../../../client/clientConfig.js'
import { createAbortError, type AbortError } from '../../../shared/Abort.js'
import {
  ACK_STATUS,
  encode,
  type AckResultStatus,
  type ChannelCtrlFrame,
  type ChannelDataFrame,
  type ChannelFrame,
  type SequencedEncoder,
} from '../../wire/frame.js'
import { TAG, countsCredit, isChannelCtrlTag, isSequencedTag } from '../../wire/tags.js'
import { assert, assertUsage } from '../../../utils/assert.js'
import { Listeners } from '../../../utils/Listeners.js'
import { toError } from '../../../utils/toError.js'
import { makeAbortError, makeBugError } from '../../../client/remoteTelefunctionCall/errors.js'
import { ShieldValidationError } from '../../../shared/ShieldValidationError.js'
import { ChannelOverflowError } from '../channelErrors.js'
import { ClientConnection } from './ClientConnection.js'
import { FC_PAGE_YIELD_BYTES, WIRE_MAX_RAW_FRAME_BYTES, type ChannelTransports } from '../../constants.js'
import { ReceiveCredit } from '../../flowControl/ReceiveCredit.js'
import { SelfTime } from '../../flowControl/SelfTime.js'
import { SendCredit } from '../../flowControl/SendCredit.js'
import { normalizeCloseTimeout } from '../normalizeCloseTimeout.js'
import { ChannelLifecycle, type ChannelLifecycleOwner, type EndingFrame } from '../ChannelLifecycle.js'
import type { Uplink } from '../../flowControl/client/Uplink.js'
import { ChannelAttach } from './ChannelAttach.js'
import type { CreditOwner } from '../../flowControl/credit.js'
import type { Downlink } from '../../flowControl/client/Downlink.js'
import type { MuxChannel, MuxConnection } from './ClientConnection.js'
import { ChannelClosedError } from '../channelErrors.js'
import { channelMessages } from '../channelMessages.js'
import { forListener, listenerAnswer } from '../listenerAnswer.js'
import { isPromise } from '../../../utils/isPromise.js'
import { createDeferred, type Deferred } from '../../../utils/createDeferred.js'
import { LossyStream, type LossyStreamHost } from '../LossyStream.js'
import type { LossyCarrier } from '../../flowControl/LossyCarrier.js'
import { SEQ_OFFSET, writeU16, writeU32 } from '../../wire/header.js'

/** A lossy send waiting for its wire's carrier: its frame, encoded once, and a publish's acknowledgement, which moves
 *  to `pendingAcks` as the publish goes. */
type LossySend = { frame: Uint8Array<ArrayBuffer>; ack: Deferred<any> | null }

/** The server ran out of room to hold an acknowledged send or its answer. */
const ACK_REFUSED_TEXT = 'Send refused: the server holds the most for this channel, or config.channel.maxMemory'

/** Options for the shared connection that carries the channel. */
type ConnectionOptions = {
  transports: ChannelTransports
  connectionKey?: string
  headers?: Record<string, string>
  telefuncUrl: string
  idleTimeout?: number
}

type ClientChannelOptions = {
  channelId: string
  ack?: boolean
  key?: string
  maxFrameBytes?: number
  connection: ConnectionOptions
}

class ClientChannel<ClientToServer = unknown, ServerToClient = unknown>
  implements ClientChannelType<ClientToServer, ServerToClient>, MuxChannel, ChannelLifecycleOwner
{
  /** @see ChannelShield in ../channel.ts — the server checks with it: `data` what this page sends, `ack` its answers
   *  to the server's ack requests. */
  declare readonly [TELEFUNC_SHIELDS]: {
    data: ChannelData<ClientToServer>
    ack: ChannelAck<ServerToClient>
  }
  readonly id: string
  readonly ack: boolean
  readonly key: string | undefined
  readonly _maxFrameBytes: number
  protected connection: MuxConnection
  private readonly listeners = new Listeners<ChannelListener<ServerToClient>>()
  private readonly binaryListeners = new Listeners<ChannelBinaryListener>()
  protected readonly lifecycle = new ChannelLifecycle({
    owner: this,
    side: 'page',
    reconnectWindowMs: () => this.connection.reconnectWindow(),
    reportError: reportChannelError,
  })
  /** The ack requests sent and not yet answered, by seq. `resolve` takes `any`: text, binary and publish sends
   *  resolve with different types, each with `parse(text)` of the answer. */
  protected pendingAcks = new Map<number, { resolve: (v: any) => void; reject: (err: Error) => void }>()
  protected selfTime = new SelfTime()
  /** Paces fire-and-forget TEXT and BINARY sends to what the server grants; see `constants.ts`. */
  protected sendCredit: SendCredit
  protected receiveCredit: ReceiveCredit
  /** @internal The credit and subscription state declared on attach. */
  readonly _attach: ChannelAttach
  /** The seq of its newest lossy send, which an ABORT takes the place of while it still waits to go. */
  protected newestLossySeq: number | undefined
  /** Its lossy sends on a wire whose carrier paces them, from the first one on: each an encoded frame its seq is
   *  written into once it goes. */
  private lossySends: LossyStream<LossySend> | null = null
  /** Its newest lossy send while it has no wire: the only one that goes once one opens. */
  private offlineLossy: LossySend | null = null
  /** The acknowledgements of publishes a newer one took the place of: each settles as the next that goes does. */
  private supersededAcks: Deferred<any>[] = []

  constructor({
    channelId,
    ack = false,
    key,
    maxFrameBytes = WIRE_MAX_RAW_FRAME_BYTES,
    connection,
  }: ClientChannelOptions) {
    this.id = channelId
    this.ack = ack
    this.key = key
    this._maxFrameBytes = maxFrameBytes
    // Registration uses the credit objects to fit the channel to its replay buffers.
    const owner: CreditOwner = {
      // Stop granting credit once the channel starts closing.
      sendByteLimit: (limit, urgency) => {
        if (!this.isClosed) this.connection.sendByteLimit(this, limit, urgency)
      },
      sendMessageLimit: (limit, urgency) => {
        if (!this.isClosed) this.connection.sendMessageLimit(this, limit, urgency)
      },
      sendBdpPing: (probe) => this.connection.sendBdpPing(this, probe),
      backlogBytes: () => this.connection.bufferedAmount(),
      deliveredBefore: (ms) => this.connection.deliveredBefore(ms),
    }
    this.sendCredit = new SendCredit({ owner, selfTime: this.selfTime, yieldBytes: FC_PAGE_YIELD_BYTES })
    this.receiveCredit = new ReceiveCredit({ owner, selfTime: this.selfTime })
    this._attach = new ChannelAttach({ channel: this, sendCredit: this.sendCredit, receiveCredit: this.receiveCredit })
    const config = resolveClientConfig()
    this.connection = ClientConnection.getOrCreate(connection.telefuncUrl, this, {
      transports: connection.transports,
      fetchImpl: (config.fetch ?? globalThis.fetch).bind(globalThis),
      connectionKey: connection.connectionKey,
      headers: connection.headers,
      idleTimeout: connection.idleTimeout,
    })
  }

  get opened(): Promise<void> {
    return this.lifecycle.opened
  }

  get closed(): Promise<ChannelCloseResult> {
    return this.lifecycle.observeClosed()
  }

  messages(options?: { signal?: AbortSignal }) {
    return channelMessages<ChannelData<ServerToClient>>(this, options)
  }

  get isClosed(): boolean {
    return this.stopped
  }

  /** True as soon as the local or remote side starts closing the channel. */
  protected get stopped(): boolean {
    return this.lifecycle.stopped
  }

  /** @internal The connection that carries this channel. */
  get _connection(): MuxConnection {
    return this.connection
  }

  send(data: ChannelData<ClientToServer>): Promise<void>
  send(data: ChannelData<ClientToServer>, opts: { ack: true }): Promise<ChannelAck<ClientToServer>>
  send(data: ChannelData<ClientToServer>, opts: { ack: false }): Promise<void>
  send(data: ChannelData<ClientToServer>, opts: { lossy: true; ack?: false }): Promise<void>
  send(
    data: ChannelData<ClientToServer>,
    opts?: { ack?: boolean; lossy?: boolean },
  ): Promise<ChannelAck<ClientToServer>> | Promise<void> {
    const t0 = performance.now()
    try {
      const ret = this.sendData(data, opts) ?? Promise.resolve()
      ret.catch(() => {})
      return ret
    } finally {
      this.selfTime.recordSince(t0)
    }
  }

  private sendData(
    data: ChannelData<ClientToServer>,
    opts?: { ack?: boolean; lossy?: boolean },
  ): void | Promise<ChannelAck<ClientToServer>> | Promise<void> {
    if (this.stopped) throw this.lifecycle.sendRefusal()
    const serialized = stringifyValue(data, 'send')
    if (opts?.lossy) {
      assertUsage(opts.ack !== true, LOSSY_WITH_ACK_TEXT)
      return this.sendLossy({ frame: this.lossyFrame(encode.text, serialized), ack: null })
    }
    this.flushLossy()
    const needsAck = opts?.ack ?? this.ack
    // Ack-bearing sends bypass credit accounting — the caller's `await` on the ack
    // Promise already serializes the next send, so credit would add nothing.
    if (needsAck) {
      return this.sendAckReq<ChannelAck<ClientToServer>, string>(encode.textAckReq, serialized).receipt
    }
    return this.sendCredit.decrement(
      this.connection.sendSequenced(this, 'data', encode.text, serialized)?.byteLength ?? 0,
    )
  }

  sendBinary(data: Uint8Array): Promise<void>
  sendBinary(data: Uint8Array, opts: { ack: true }): Promise<unknown>
  sendBinary(data: Uint8Array, opts: { ack: false }): Promise<void>
  sendBinary(data: Uint8Array, opts: { lossy: true; ack?: false }): Promise<void>
  sendBinary(data: Uint8Array, opts?: { ack?: boolean; lossy?: boolean }): Promise<unknown> | Promise<void> {
    const t0 = performance.now()
    try {
      const ret = this._sendBinary(data, opts) ?? Promise.resolve()
      ret.catch(() => {})
      return ret
    } finally {
      this.selfTime.recordSince(t0)
    }
  }

  _sendBinary(data: Uint8Array, opts?: { ack?: boolean; lossy?: boolean }): void | Promise<unknown> | Promise<void> {
    if (this.stopped) throw this.lifecycle.sendRefusal()
    if (opts?.lossy) {
      assertUsage(opts.ack !== true, LOSSY_WITH_ACK_TEXT)
      // Its frame is a copy: the caller may write into its bytes once `sendBinary` returned.
      return this.sendLossy({ frame: this.lossyFrame(encode.binary, data), ack: null })
    }
    this.flushLossy()
    // Ack-bearing path bypasses credit; see `sendData` for rationale.
    if (opts?.ack === true) {
      return this.sendAckReq<unknown, Uint8Array>(encode.binaryAckReq, data).receipt
    }
    return this.sendCredit.decrement(this.connection.sendSequenced(this, 'data', encode.binary, data)?.byteLength ?? 0)
  }

  /** The listener takes effect immediately while the channel is open. */
  listen(callback: ChannelListener<ServerToClient>, options?: { signal?: AbortSignal }): Unsubscribe {
    if (this.lifecycle.ended) return neverOpened(this.endError())
    return unsubscribeOf(this.listeners.add(callback, options))
  }

  listenBinary(callback: ChannelBinaryListener, options?: { signal?: AbortSignal }): Unsubscribe {
    if (this.lifecycle.ended) return neverOpened(this.endError())
    return unsubscribeOf(this.binaryListeners.add(callback, options))
  }

  /** The error for operations that cannot finish after the channel ends. */
  protected endError(): Error {
    return this.lifecycle.closeError ?? new ChannelClosedError()
  }

  onClose(callback: ChannelCloseCallback, options?: { signal?: AbortSignal }): () => void {
    return this.lifecycle.onClose(callback, options)
  }

  onOpen(callback: () => void, options?: { signal?: AbortSignal }): () => void {
    return this.lifecycle.onOpen(callback, options)
  }

  close(opts?: ChannelCloseOptions): Promise<ChannelCloseResult> {
    return this.lifecycle.close(normalizeCloseTimeout(opts?.timeout))
  }

  /** @internal */
  _sendEnding(frame: EndingFrame): void {
    switch (frame.kind) {
      case 'close':
        this.connection.sendCloseRequest(this, frame.timeoutMs)
        return
      case 'closeAck':
        this.connection.sendCloseAck(this)
        return
      case 'closeDone':
        this.connection.sendCloseDone(this)
        return
      case 'timedOut':
        this.connection.sendCloseTimedOut(this)
    }
  }

  /** @internal */
  _stopSending(): void {
    this.flushLossy()
  }

  abort(): void
  abort(abortValue: unknown, message?: string): void
  abort(abortValue?: unknown, message?: string): void {
    if (this.lifecycle.ended) return
    const reason = serializeBoundedAbortReason(abortValue, this.connection.abortReasonLimit(this))
    this.abortWith(reason, message)
    if (reason.refusal) throw reason.refusal.error
  }

  /** Ends the channel with `reason`, sent to the server, unless serializing it, which runs the app's getters and
   *  `toJSON`, ended it already. */
  private abortWith(reason: AbortReason, message?: string): void {
    const err = createAbortError(reason.value, message)
    // What waits in the mailbox never went, and none of it may go after the ABORT.
    this.dropLossySends(err)
    this.lifecycle.endWith(err, () => {
      // Drop the newest lossy send if it is still queued.
      this.connection.sendAbort(this, reason.serialized, this.newestLossySeq)
    })
  }

  // ── Called by transport connection ──

  _onTransportOpen(batched: boolean, uplink: Uplink, downlink: Downlink): void {
    if (this.stopped) return
    this.leaveLossyCarrier(this.connection.lossyCarrier(this))
    this.lossySends?.mayGo()
    // What it sent last with no wire goes on this one.
    const offline = this.offlineLossy
    this.offlineLossy = null
    if (offline !== null) this.sendLossy(offline)
    if (batched) this.receiveCredit.useBatchTransportInitial()
    else this.receiveCredit.undoBatchTransportInitial()
    this.receiveCredit.attach(uplink, uplink.roundTrips, downlink)
    this.lifecycle.fireOpen()
  }

  protected onPeerMessage(data: string, bytes: number): void {
    const t0 = performance.now()
    try {
      this.receiveCredit.onReceived(bytes)
      this.callListeners(this.listeners, parse(data) as ChannelData<ServerToClient>, bytes)
    } finally {
      this.selfTime.recordSince(t0)
    }
  }

  protected onPeerAckReqMessage(data: string, seq: number): Promise<void> {
    return this.lifecycle.trackAck(this.answerAckReq(this.listeners, parse(data) as ChannelData<ServerToClient>, seq))
  }

  protected onPeerBinaryAckReqMessage(data: Uint8Array, seq: number): Promise<void> {
    return this.lifecycle.trackAck(this.answerAckReq(this.binaryListeners, data, seq))
  }

  protected onPeerBinaryMessage(data: Uint8Array<ArrayBuffer>, bytes: number): void {
    const t0 = performance.now()
    try {
      this.receiveCredit.onReceived(bytes)
      this.callListeners(this.binaryListeners, data, bytes)
    } finally {
      this.selfTime.recordSince(t0)
    }
  }

  /** Calls each of `listeners` with `value`; its `bytes` are consumed once the promises they return settle. A listener
   *  that throws `Abort` stops the rest. */
  private callListeners<T>(listeners: Listeners<(value: T) => unknown>, value: T, bytes: number): void {
    const pending: Promise<unknown>[] = []
    const list = listeners.list()
    for (const [i, { listener }] of list.entries()) {
      if (!listener) continue
      try {
        const result = listener(forListener(value, list, i))
        if (isPromise(result)) {
          pending.push(result.catch((err: unknown) => this.lifecycle.handleCallbackError(err)))
        }
      } catch (err) {
        if (this.lifecycle.handleCallbackError(err)) return
      }
    }
    if (pending.length > 0) {
      Promise.all(pending).finally(() => this.receiveCredit.onConsumed(bytes))
    } else {
      this.receiveCredit.onConsumed(bytes)
    }
  }

  /** @internal — Entry point for every per-channel wire frame. The connection routes
   *  here for any frame carrying an index; this method then splits ctrl vs data. */
  _dispatchFrame(frame: ReceivedFrame<ChannelFrame>): void {
    if (isChannelCtrlTag(frame.tag)) {
      this.dispatchCtrl(frame as ChannelCtrlFrame)
      return
    }
    const data = frame as ReceivedFrame<ChannelDataFrame>
    if (!countsCredit(data.tag)) this.receiveCredit.onReceivedUncounted(data.bytes)
    this.dispatchDataFrame(data)
  }

  /** @internal — Tag-keyed data-frame switch. `ClientBroadcast` overrides to add the
   *  PUBLISH variants and falls back to `super` for the common cases. Receive-time
   *  BDP accounting happens inside `onPeerMessage` and `onPeerBinaryMessage`. */
  protected dispatchDataFrame(frame: ReceivedFrame<ChannelDataFrame>): void {
    switch (frame.tag) {
      case TAG.TEXT:
        if (frame.lossy) this.receiveCredit.confirmSoon()
        this.onPeerMessage(frame.text, frame.bytes)
        return
      case TAG.TEXT_ACK_REQ:
        void this.onPeerAckReqMessage(frame.text, frame.seq)
        return
      case TAG.BINARY:
        if (frame.lossy) this.receiveCredit.confirmSoon()
        this.onPeerBinaryMessage(frame.data as Uint8Array<ArrayBuffer>, frame.bytes)
        return
      case TAG.BINARY_ACK_REQ:
        void this.onPeerBinaryAckReqMessage(frame.data, frame.seq)
        return
      case TAG.ACK_RES:
        this.onPeerAckRes(frame.ackedSeq, frame.text, frame.status)
        return
      case TAG.PUBLISH:
      case TAG.PUBLISH_ACK_REQ:
      case TAG.PUBLISH_BINARY:
      case TAG.PUBLISH_BINARY_ACK_REQ:
      case TAG.PUBLISH_TO:
        // A plain channel drops a publish: `ClientBroadcast` takes PUBLISH and PUBLISH_BINARY before this switch, and
        // the server sends no publish ack request.
        return
    }
  }

  /** @internal — Per-channel ctrl-message switch. Wire-level ctrls (PING/PONG/
   *  FIN/RECONCILED) and channel-termination ctrls (ABORT/ERROR — which involve
   *  connection-side cleanup) are handled by the connection and never reach here. */
  protected dispatchCtrl(frame: ChannelCtrlFrame): void {
    switch (frame.tag) {
      case TAG.CLOSE:
        this.lifecycle.peerClose(normalizeCloseTimeout(frame.timeoutMs))
        return
      case TAG.CLOSE_ACK:
        this.lifecycle.peerCloseAck()
        return
      case TAG.CLOSE_DONE:
        this.lifecycle.peerCloseDone()
        return
      case TAG.WINDOW:
        this.sendCredit.onPeerByteWindow(frame.bytes)
        this.lossySends?.mayGo()
        return
      case TAG.MSG_WINDOW:
        this.sendCredit.onPeerMessageWindow(frame.count)
        this.lossySends?.mayGo()
        return
      case TAG.BDP_PING:
        this.connection.sendBdpPingAck(this, {
          probe: frame.probe,
          backlog: this.sendCredit.onPing(),
          pathRtt: this.receiveCredit.pathRtt(),
        })
        return
      case TAG.BDP_PING_ACK:
        this.receiveCredit.onPingAck(frame)
        return
      // WANT is server-side only; ABORT/ERROR handled by connection.
    }
  }

  /** Settle an outstanding ack-bearing send. Mirrors server-side `onPeerAckRes`. */
  protected onPeerAckRes(ackedSeq: number, text: string, status: AckResultStatus): void {
    const pending = this.pendingAcks.get(ackedSeq)
    if (!pending) return
    try {
      switch (status) {
        case ACK_STATUS.OK:
          pending.resolve(parse(text))
          return
        case ACK_STATUS.ABORT:
          pending.reject(makeAbortError(parse(text)))
          return
        case ACK_STATUS.ERROR:
          pending.reject(makeBugError(text || undefined))
          return
        case ACK_STATUS.SHIELD_ERROR:
          pending.reject(new ShieldValidationError(text))
          return
        case ACK_STATUS.OVERFLOW:
          pending.reject(new ChannelOverflowError(ACK_REFUSED_TEXT))
      }
    } catch (err) {
      pending.reject(toError(err))
      throw err
    } finally {
      this.pendingAcks.delete(ackedSeq)
    }
  }

  _onEnded(err?: Error): void {
    this.lifecycle.endWith(err)
  }

  /** @internal The connection will not reconnect. */
  _onConnectionLost(err: Error): void {
    this.lifecycle.connectionLost(err)
  }

  // ── Private ──

  private async answerAckReq<T>(listeners: Listeners<(data: T) => unknown>, data: T, seq: number): Promise<void> {
    if (listeners.size === 0) {
      this.connection.sendAckRes(this, seq, 'No listener registered for ack request', ACK_STATUS.ERROR)
      return
    }
    let answer: string | null
    try {
      answer = await listenerAnswer(listeners.list(), data)
    } catch (err) {
      if (this.lifecycle.handleCallbackError(err)) return
      this.connection.sendAckRes(this, seq, 'Internal client channel error — see client logs', ACK_STATUS.ERROR)
      return
    }
    if (answer === null) {
      this.connection.sendAckRes(
        this,
        seq,
        'Only one channel listener may return an acknowledgement value',
        ACK_STATUS.ERROR,
      )
      return
    }
    this.connection.sendAckRes(this, seq, answer)
  }

  /** Puts `send` in the mailbox of its lossy stream on its wire; with no wire, it waits as the newest alone. */
  private sendLossy(send: LossySend): void {
    const sends = this.lossyStreamOnWire()
    if (sends === null) this.holdOffline(send)
    else sends.send(send)
  }

  /** Sends a lossy publish of `frame`: where it takes the place of one waiting for a wire or in its wire's mailbox, it
   *  shares that one's acknowledgement. */
  protected sendLossyPublish<T>(frame: Uint8Array<ArrayBuffer>): Promise<T> {
    const sends = this.lossyStreamOnWire()
    let waiting = this.offlineLossy
    if (sends !== null) waiting = sends.replaces() ? sends.held : null
    const shared = waiting?.ack ?? null
    if (waiting !== null && shared !== null) {
      // The one waiting goes without its acknowledgement, which the new one takes.
      waiting.ack = null
      if (sends === null) this.offlineLossy = { frame, ack: shared }
      else sends.send({ frame, ack: shared })
      return shared.promise
    }
    const ack = createDeferred<T>()
    if (sends === null) this.holdOffline({ frame, ack })
    else sends.send({ frame, ack })
    return this.lifecycle.trackAck(ack.promise)
  }

  /** `send` takes the place of the lossy send waiting for a wire: that one's acknowledgement settles as the next that
   *  goes does. */
  private holdOffline(send: LossySend): void {
    const replaced = this.offlineLossy?.ack
    if (replaced) this.supersededAcks.push(replaced)
    this.offlineLossy = send
  }

  /** `data` encoded as its lossy frame, its header's index and seq written once it goes. Throws where the server
   *  accepts no frame that large, before it takes the place of another. */
  protected lossyFrame<D>(encodeFrame: SequencedEncoder<D>, data: D): Uint8Array<ArrayBuffer> {
    const frame = encodeFrame(0, data, 0)
    this.connection.assertFits(this, lossyAt, frame)
    return frame
  }

  /** Its lossy sends on its wire, null where no carrier paces them. */
  private lossyStreamOnWire(): LossyStream<LossySend> | null {
    const carrier = this.connection.lossyCarrier(this)
    this.leaveLossyCarrier(carrier)
    if (carrier === null) return null
    // The page's sender keeps one lane, which an ask follows.
    this.lossySends ??= new LossyStream({ host: this.lossyStreamHost(), carrier, lane: 0 })
    return this.lossySends
  }

  /** Commits what its lossy stream holds on a wire it no longer sends on: the replay carries that to the next. */
  private leaveLossyCarrier(carrier: LossyCarrier | null): void {
    if (this.lossySends === null || this.lossySends.carrier === carrier) return
    this.lossySends.flush()
    this.lossySends = null
  }

  /** Its lossy sends go uncommitted, and the publishes among them reject with `err`. */
  private dropLossySends(err: Error): void {
    this.lossySends?.dispose()
    this.lossySends = null
    const offline = this.offlineLossy?.ack
    if (offline) this.supersededAcks.push(offline)
    this.offlineLossy = null
    for (const { reject } of this.supersededAcks) reject(err)
    this.supersededAcks = []
  }

  /** Commits its lossy sends as its wire's carrier grants them; until then they wait in the stream's mailbox. */
  private lossyStreamHost(): LossyStreamHost<LossySend> {
    return {
      hand: (send) => this.handLossySend(send),
      // Its frame is its own copy, encoded at the send.
      hold: () => {},
      letGo: ({ ack }) => {
        // One that went gave its acknowledgement to `pendingAcks`.
        if (ack !== null) this.supersededAcks.push(ack)
      },
      bytes: ({ frame }) => frame.byteLength,
      outOfCredit: () => this.sendCredit.isOutOfCredit(),
      waitsOnWire: () => this.connection.waitsAhead(this),
    }
  }

  /** A send counts against its credit; a publish, which bypasses it, is answered by its acknowledgement, and so are those
   *  it took the place of. */
  private handLossySend(send: LossySend): void {
    const { frame, ack } = send
    if (ack === null) {
      const sent = this.connection.sendSequenced(this, 'data', lossyAt, frame)
      this.sendCredit.count(sent?.byteLength ?? 0)
      this.newestLossySeq = sent?.seq
      return
    }
    send.ack = null
    const sent = this.connection.sendSequenced(this, 'ack', lossyAt, frame, (seq) => this.pendingAcks.set(seq, ack))
    this.newestLossySeq = sent?.seq
    if (this.supersededAcks.length > 0) void settleAs(ack.promise, this.supersededAcks)
    this.supersededAcks = []
  }

  /** Commits its lossy sends, oldest first, ahead of the reliable frame that follows them. */
  private flushLossy(): void {
    this.lossySends?.flush()
    const offline = this.offlineLossy
    if (offline === null) return
    this.offlineLossy = null
    this.handLossySend(offline)
  }

  /** Registers the acknowledgement before handing the frame to the transport. */
  protected sendAckReq<T, D>(
    encodeFrame: SequencedEncoder<D>,
    data: D,
  ): { receipt: Promise<T>; seq: number | undefined } {
    const ack = createDeferred<T>()
    const sent = this.connection.sendSequenced(this, 'ack', encodeFrame, data, (seq) => {
      this.pendingAcks.set(seq, ack)
    })
    return { receipt: this.lifecycle.trackAck(ack.promise), seq: sent?.seq }
  }

  /** @internal */
  _otherEnded(): void {
    this.connection.serverEnded(this)
  }

  /** @internal */
  _finalize(err: Error | undefined): void {
    const ackErr = err ?? new ChannelClosedError()
    this.dropLossySends(ackErr)
    this.listeners.clear()
    this.binaryListeners.clear()
    this.sendCredit.shutdown(this.lifecycle.waitingSendOutcome)
    this.receiveCredit.detach()
    for (const { reject } of this.pendingAcks.values()) reject(ackErr)
    this.pendingAcks.clear()
    this.connection.unregister(this)
  }

  /** @internal */
  _abortFromCallback(err: AbortError): void {
    const reason = serializeBoundedAbortReason(err.abortValue, this.connection.abortReasonLimit(this))
    this.abortWith(reason, err.message)
    if (reason.refusal) reportChannelError(reason.refusal.error)
  }
}

/** A lossy frame, encoded once, takes its channel's index and its seq as it goes. */
function lossyAt(ix: number, frame: Uint8Array<ArrayBuffer>, seq: number): Uint8Array<ArrayBuffer> {
  writeU16(frame, 1, ix)
  writeU32(frame, SEQ_OFFSET, seq)
  return frame
}

function reportChannelError(err: unknown): void {
  console.error('[telefunc:channel-error]', toError(err))
}

/** Settles each of `deferreds` as `promise` settles. */
async function settleAs(promise: Promise<unknown>, deferreds: Deferred<any>[]): Promise<void> {
  try {
    const value = await promise
    for (const { resolve } of deferreds) resolve(value)
  } catch (err) {
    for (const { reject } of deferreds) reject(err)
  }
}
