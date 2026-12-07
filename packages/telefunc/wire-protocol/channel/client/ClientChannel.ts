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
import { createAbortError, type AbortError } from '../../../shared/Abort.js'
import {
  ACK_STATUS,
  encode,
  type AckResultStatus,
  type ChannelCtrlFrame,
  type ChannelDataFrame,
  type ChannelFrame,
  type GrantRow,
  type SequencedEncoder,
} from '../../wire/frame.js'
import { TAG, countsCredit, isChannelCtrlTag } from '../../wire/tags.js'
import { assertUsage } from '../../../utils/assert.js'
import { Listeners } from '../../../utils/Listeners.js'
import { toError } from '../../../utils/toError.js'
import { makeAbortError, makeBugError } from '../../../client/remoteTelefunctionCall/errors.js'
import { ShieldValidationError } from '../../../shared/ShieldValidationError.js'
import type { Session } from './Session.js'
import { ClientConnection } from './ClientConnection.js'
import { FC_PAGE_YIELD_BYTES, WIRE_MAX_RAW_FRAME_BYTES, type ChannelTransports } from '../../constants.js'
import { ReceiveCredit } from '../../flowControl/ReceiveCredit.js'
import { SelfTime } from '../../flowControl/SelfTime.js'
import { SendCredit } from '../../flowControl/SendCredit.js'
import { normalizeCloseTimeout } from '../normalizeCloseTimeout.js'
import { ChannelLifecycle, type ChannelLifecycleOwner, type EndingFrame } from '../ChannelLifecycle.js'
import { ChannelAttach } from './ChannelAttach.js'
import type { CreditOwner } from '../../flowControl/credit.js'
import type { MuxChannel, MuxConnection } from './ClientConnection.js'
import { ChannelClosedError, ChannelOverflowError } from '../channelErrors.js'
import { channelMessages } from '../channelMessages.js'
import { forListener, listenerAnswer } from '../listenerAnswer.js'
import { isPromise } from '../../../utils/isPromise.js'
import { createDeferred, type Deferred } from '../../../utils/createDeferred.js'
import { utf8ByteLength } from '../../../utils/utf8ByteLength.js'
import { HEADER } from '../../wire/header.js'
import { LossyStream, type LossyHost } from '../LossyStream.js'

/** A lossy send in its channel's mailbox: its frame's bytes, what sends it once its path takes it and whether that ran,
 *  and what runs where a newer one takes its place first. */
type LossySend = { bytes: number; go: () => void; went: boolean; skipped: () => void }

/** The server ran out of room to hold an acknowledged send or its answer. */
const ACK_REFUSED_TEXT = 'Send refused: the server holds the most for this channel, or config.channel.maxMemory'

/** Options for the shared connection that carries the channel. */
type ConnectionOptions = {
  transports: ChannelTransports
  connectionKey?: string
  headers?: Record<string, string>
  telefuncUrl: string
  idleTimeout?: number
  session: Session
  fetchImpl: typeof globalThis.fetch
}

type ClientChannelOptions = {
  channelId: string
  ack?: boolean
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
  readonly _maxFrameBytes: number
  protected connection: MuxConnection
  private readonly isolated: boolean
  private readonly listeners = new Listeners<ChannelListener<ServerToClient>>()
  private readonly binaryListeners = new Listeners<ChannelBinaryListener>()
  protected readonly lifecycle = new ChannelLifecycle({
    owner: this,
    side: 'page',
    reconnectWindowMs: () => this.connection.reconnectWindow(),
    reportError: reportChannelError,
  })
  /** The ack requests sent and not yet answered, by seq. Each takes `any`: text, binary and publish sends resolve with
   *  different types, each with `parse(text)` of the answer. */
  protected pendingAcks = new Map<number, Deferred<any>>()
  protected selfTime = new SelfTime()
  /** Paces fire-and-forget TEXT and BINARY sends to what the server grants; see `constants.ts`. */
  protected sendCredit: SendCredit
  protected receiveCredit: ReceiveCredit
  /** @internal The credit and subscription state declared on attach. */
  readonly _attach: ChannelAttach
  /** The newest lossy send can be replaced if it is still queued. */
  protected newestLossySeq: number | undefined
  /** Its lossy sends, kept in a mailbox until the wire's path has room for them. */
  private readonly lossySends = new LossyStream<LossySend>(this.lossyHost())

  constructor({ channelId, ack = false, maxFrameBytes = WIRE_MAX_RAW_FRAME_BYTES, connection }: ClientChannelOptions) {
    this.id = channelId
    this.ack = ack
    this._maxFrameBytes = maxFrameBytes
    // Registration caps the credit windows at what the server's `maxMemory` allows.
    const owner: CreditOwner = {
      // Stop granting credit once the channel starts closing.
      grant: (urgency) => {
        if (!this.isClosed) this.connection.grant(this, () => this.receiveCredit.limits(), urgency)
      },
      demand: (axes) => this.connection.demand(this, axes),
      rideMs: () => this.connection.rideMs(),
    }
    this.sendCredit = new SendCredit({
      owner,
      selfTime: this.selfTime,
      yieldBytes: FC_PAGE_YIELD_BYTES,
      yieldScheduler: connection.session.yieldScheduler,
    })
    this.receiveCredit = new ReceiveCredit({ owner, selfTime: this.selfTime })
    this._attach = new ChannelAttach({ sendCredit: this.sendCredit, receiveCredit: this.receiveCredit })
    this.isolated = connection.session.isolated
    this.connection = ClientConnection.getOrCreate(connection.telefuncUrl, this, {
      transports: connection.transports,
      fetchImpl: connection.fetchImpl,
      session: connection.session,
      connectionKey: connection.connectionKey,
      headers: connection.headers,
      idleTimeout: connection.idleTimeout,
    })
  }

  get opened(): Promise<void> {
    return this.lifecycle.opened
  }

  get closed(): Promise<ChannelCloseResult> {
    return this.lifecycle.closed
  }

  messages(options?: { signal?: AbortSignal }) {
    return channelMessages<ChannelData<ServerToClient>>(this, options)
  }

  get isClosed(): boolean {
    return this.stopped
  }

  get isConnected(): boolean {
    return this.lifecycle.connected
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
      return this.sendLossy({
        bytes: HEADER + utf8ByteLength(serialized),
        go: () => this.handLossy(encode.text, serialized),
      })
    }
    // A frame too large throws before the lossy sends waiting go.
    if (this.lossySends.held !== null) this.connection.assertFits(this, HEADER + utf8ByteLength(serialized))
    this.lossySends.flush()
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
      let kept = data
      return this.sendLossy({
        bytes: HEADER + data.byteLength,
        go: () => this.handLossy(encode.binary, kept),
        keep: () => (kept = new Uint8Array(kept)),
      })
    }
    if (this.lossySends.held !== null) this.connection.assertFits(this, HEADER + data.byteLength)
    this.lossySends.flush()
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

  onDisconnect(callback: () => void, options?: { signal?: AbortSignal }): void {
    this.lifecycle.onDisconnect(callback, options)
  }

  onReconnect(callback: () => void, options?: { signal?: AbortSignal }): void {
    this.lifecycle.onReconnect(callback, options)
  }

  close(opts?: ChannelCloseOptions): Promise<ChannelCloseResult> {
    const timeout = normalizeCloseTimeout(opts?.timeout)
    if (!this.isolated) return this.lifecycle.close(timeout)
    return this.closeIsolated(timeout)
  }

  private async closeIsolated(timeout: number): Promise<ChannelCloseResult> {
    const deadline = Date.now() + timeout
    const result = await this.lifecycle.close(timeout)
    await this.connection.waitForDisposal(deadline)
    return result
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
    this.lossySends.flush()
  }

  /** Its lossy sends that wait go, unsent: it sends nothing more. */
  protected disposeLossy(): void {
    this.lossySends.dispose()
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
    try {
      this.lifecycle.endWith(createAbortError(reason.value, message), () => {
        // Drop the lossy sends that wait, and the newest that went if it is still queued.
        this.disposeLossy()
        this.connection.sendAbort(this, reason.serialized, this.newestLossySeq)
      })
    } finally {
      if (this.isolated) this.connection.disposeIfIsolatedAndIdle()
    }
  }

  // ── Called by transport connection ──

  _onTransportOpen(): void {
    if (this.stopped) {
      this.lifecycle.fireReconnect()
      return
    }
    this.receiveCredit.attach()
    this.lifecycle.fireOpen()
  }

  /** @internal Its wire went away, and the connection reconnects. */
  _onTransportDisconnect(): void {
    this.lifecycle.fireDisconnect()
  }

  /** @internal */
  _onGrant({ byteLimit, msgLimit }: GrantRow): void {
    this.sendCredit.onPeerGrant(byteLimit, msgLimit)
    this.lossySends.mayGo()
  }

  /** @internal */
  _onDemand(axes: number, round: number): void {
    if (!this.stopped) this.receiveCredit.onDemand(axes, round)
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
   *  PUBLISH variants and falls back to `super` for the common cases. */
  protected dispatchDataFrame(frame: ReceivedFrame<ChannelDataFrame>): void {
    switch (frame.tag) {
      case TAG.TEXT:
        this.onPeerMessage(frame.text, frame.bytes)
        return
      case TAG.TEXT_ACK_REQ:
        void this.onPeerAckReqMessage(frame.text, frame.seq)
        return
      case TAG.BINARY:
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
          pending.reject(new ChannelOverflowError(text || ACK_REFUSED_TEXT))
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

  /** Replace the newest lossy frame if it is still queued on a slow uplink, and return the change in byte count. */
  protected replaceNewestLossy<D>(encodeFrame: SequencedEncoder<D>, data: D): number | null {
    const seq = this.newestLossySeq
    return seq === undefined ? null : this.connection.replaceWaiting(this, seq, encodeFrame, data)
  }

  /** Sends a lossy value, a frame of `bytes`, once its path takes it (`LossyStream`): `go` sends it, unless a newer one
   *  takes its place first, which `skipped` is told. `keep` runs where it still waits as this returns: its caller may
   *  write into its bytes from then on. It waits in `mailbox`: the channel's own, or one of a stream of its own. */
  protected sendLossy(
    { bytes, go, keep, skipped = () => {} }: { bytes: number; go: () => void; keep?: () => void; skipped?: () => void },
    mailbox: LossyStream<LossySend> = this.lossySends,
  ): void {
    // A value too large throws before it takes the place of those waiting.
    this.connection.assertFits(this, bytes)
    const send: LossySend = { bytes, go, went: false, skipped }
    mailbox.send(send)
    if (!send.went) keep?.()
  }

  /** A mailbox for a stream of lossy sends of its own, which takes turns with the channel's others on its path. */
  protected lossyMailbox(): LossyStream<LossySend> {
    return new LossyStream(this.lossyHost())
  }

  private lossyHost(): LossyHost<LossySend> {
    return {
      path: () => this.connection.lossyPath(this),
      hand: (send) => {
        send.went = true
        send.go()
      },
      hold: () => {},
      letGo: (send) => {
        if (!send.went) send.skipped()
      },
      // The newest that went and still waits on the wire takes the next in its place (`replaceNewestLossy`).
      dropReplaceable: () => {},
      outOfCredit: () => this.sendCredit.isOutOfCredit(),
      bytes: ({ bytes }) => bytes,
    }
  }

  private handLossy<D>(encodeFrame: SequencedEncoder<D>, data: D): void {
    const added = this.replaceNewestLossy(encodeFrame, data)
    if (added !== null) {
      this.sendCredit.adjustBytes(added)
      return
    }
    const sent = this.connection.sendSequenced(this, 'data', encodeFrame, data)
    this.sendCredit.count(sent?.byteLength ?? 0)
    this.newestLossySeq = sent?.seq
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
    // Serializing the value ended the channel (a getter or `toJSON()` of it aborted it): nothing went, so nothing answers.
    if (sent === null) ack.reject(this.lifecycle.sendRefusal())
    return { receipt: this.lifecycle.trackAck(ack.promise), seq: sent?.seq }
  }

  /** @internal */
  _end(err?: Error): void {
    this.lifecycle.endWith(err)
  }

  /** @internal */
  _otherEnded(): void {
    this.connection.serverEnded(this)
  }

  /** @internal */
  _finalize(err: Error | undefined): void {
    this.disposeLossy()
    this.listeners.clear()
    this.binaryListeners.clear()
    this.sendCredit.shutdown(this.lifecycle.waitingSendOutcome)
    const ackErr = err ?? new ChannelClosedError()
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

function reportChannelError(err: unknown): void {
  console.error('[telefunc:channel-error]', toError(err))
}
