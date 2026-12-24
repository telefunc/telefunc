export { ClientConnection }
export type {
  ClientChannelTransport,
  ClientConnectionOptions,
  DueWant,
  MuxChannel,
  MuxConnection,
  OutboundFrame,
  OutboundFrameKind,
}

import type { ReceivedFrame } from './pairPublishes.js'
import type { Session } from './Session.js'
import { assert, assertUsage } from '../../../utils/assert.js'
import { NetworkError } from '../../../shared/NetworkError.js'
import { reconnectWindowOf } from '../../wire/pingDeadline.js'
import {
  CHANNEL_CLIENT_REPLAY_BUFFER_BYTES,
  CHANNEL_PING_INTERVAL_MS,
  CHANNEL_RECONNECT_TIMEOUT_MS,
  MAX_CHANNELS_PER_CONNECTION,
  type ChannelTransport,
  type ChannelTransports,
} from '../../constants.js'
import type { SentUrgency, Urgency } from '../../flowControl/credit.js'
import { ACK_STATUS, encode } from '../../wire/frame.js'
import type { AckResultStatus, ChannelFrame, GrantRow, SequencedEncoder } from '../../wire/frame.js'
import type { ReconciledPayload, Want } from '../../wire/payloads.js'
import type { Heartbeat } from './Heartbeat.js'
import type { AbortReasonLimit } from '../channel.js'
import { WIRE_ERROR_CODE } from '../../wire/tags.js'
import { HEADER } from '../../wire/header.js'
import { utf8ByteLength } from '../../../utils/utf8ByteLength.js'
import { ChannelTable } from './ChannelTable.js'
import { ReplayBuffer } from './ReplayBuffer.js'
import { SendQueue, type FrameAt } from './SendQueue.js'
import type { ChannelAttach } from './ChannelAttach.js'
import type { WireLink } from './WireLink.js'
import type { LossyPath } from '../LossyStream.js'
import type { WireLifecycle, WireLifecycleOwner } from './WireLifecycle.js'

type OutboundFrameKind = 'reconcile' | 'control' | SentUrgency | 'ack' | 'data' | 'heartbeat'

/** A frame and its kind, which it keeps through every wait. `released`: it waited (held back, for headroom, or in the
 *  replay), and goes by the sooner of its kind's deadline and the release's. */
type OutboundFrame = {
  kind: OutboundFrameKind
  frame: Uint8Array<ArrayBuffer>
  released?: boolean
}

interface MuxChannel {
  readonly id: string
  readonly isClosed: boolean
  /** The largest frame the server accepts from this channel, on any wire. */
  readonly _maxFrameBytes: number
  /** The channel is open on the transport's wire. */
  _onTransportOpen(): void
  /** Entry point for every per-channel wire frame (data + per-channel ctrl). The
   *  channel splits ctrl vs data internally. Wire-level frames (PING/PONG/
   *  FIN/RECONCILED), channel-termination ctrls (ABORT/ERROR) and ATTACH_RESULT stay with the
   *  connection — they involve connection-side cleanup. */
  _dispatchFrame(frame: ReceivedFrame<ChannelFrame>): void
  /** The server granted this channel's sends up to its limits, and has its frames through `lastSeq`. */
  _onGrant(row: GrantRow): void
  /** The server's credit for this channel ran out on `axes`, in rounds of `round` ms (`Infinity`: unmeasured). */
  _onDemand(axes: number, round: number): void
  _onEnded(err?: Error): void
  /** The channel's wire went away, and the connection reconnects. */
  _onTransportDisconnect(): void
  /** Its connection is gone for good. */
  _onConnectionLost(err: Error): void
  /** What it declares each time it attaches: its credits and, for a broadcast, its want. */
  readonly _attach: ChannelAttach
}

interface MuxConnection {
  sendSequenced<T>(
    channel: MuxChannel,
    kind: 'data' | 'ack',
    encodeFrame: SequencedEncoder<T>,
    data: T,
    onQueued?: (seq: number) => void,
  ): { seq: number; byteLength: number } | null
  /** Puts a newer frame in the place of the channel's frame `seq` while that still waits to go and is the channel's last,
   *  and returns the bytes it adds over that one: null once it went, or once the channel sent a frame after it. */
  replaceWaiting<T>(channel: MuxChannel, seq: number, encodeFrame: SequencedEncoder<T>, data: T): number | null
  /** Throws where a frame of `bytes` is larger than the server accepts from `channel`, as its send would. */
  assertFits(channel: MuxChannel, bytes: number): void
  /** The path `channel`'s lossy sends take, null while they can't go on a wire now (`LossyStream`). */
  lossyPath(channel: MuxChannel): LossyPath | null
  sendAckRes(channel: MuxChannel, ackedSeq: number, result: string, status?: AckResultStatus): void
  /** `inPlaceOf`: a lossy send's seq, which the ABORT takes the place of where that still waits and is the channel's
   *  last, so it never goes. */
  sendAbort(channel: MuxChannel, abortValue: string, inPlaceOf?: number): void
  /** The most of an abort reason the server accepts from `channel`: it ends any wire a larger frame arrives on. */
  abortReasonLimit(channel: MuxChannel): AbortReasonLimit
  sendCloseRequest(channel: MuxChannel, timeoutMs: number): void
  sendCloseAck(channel: MuxChannel): void
  sendCloseDone(channel: MuxChannel): void
  sendCloseTimedOut(channel: MuxChannel): void
  /** `channel` owes the server its limits, which `limits` reads as the wire's next RECEIPT goes. */
  grant(channel: MuxChannel, limits: () => { byteLimit: number; msgLimit: number }, urgency: Urgency): void
  /** `channel`'s credit ran out on the axes `starved` reads. */
  demand(channel: MuxChannel, starved: () => number): void
  /** In ms, how long a grant that rides waits for the wire's next frame up (`ClientChannelTransport.rideMs`). */
  rideMs(): number
  /** In ms, the batch POSTs' heartbeat hold that byte credit is sized to
   *  (`CreditOwner.batchHoldMs`). */
  batchHoldMs(): number
  /** Bytes the wire holds that haven't gone out. */
  bufferedAmount(): number
  sendWant(channel: MuxChannel, want: Want): void
  /** `channel` declares its want as this task ends, or before the page sends a
   *  channel's frame or calls the server. */
  wantDue(channel: DueWant): void
  /** The server confirmed every want `channel` sent: a call carries none of it. */
  wantSettled(channel: MuxChannel): void
  unregister(channel: MuxChannel): void
  /** The server ended `channel`, which then sends nothing more: the server needs nothing more of what it sent. */
  serverEnded(channel: MuxChannel): void
  reconnectWindow(): number
}

type ClientConnectionOptions = {
  transports: ChannelTransports
  fetchImpl: typeof fetch
  session: Session
  /** Client-side cache-key extension — distinct values get distinct `ClientConnection` instances. Never sent on the wire. */
  connectionKey?: string
  /** User headers (config.headers + per-call `withContext({ headers })`) merged into every transport fetch. The first
   *  channel's headers serve every channel the connection carries. */
  headers?: Record<string, string>
  /** Override the idle-close delay after all channels close. Default: the server's `idleTimeout` once a RECONCILED says
   *  it, 60 000 ms before. Pass 0 to dispose immediately. */
  idleTimeout?: number
}

type ClientChannelTransport = {
  readonly type: ChannelTransport
  /** True if the request that opens the wire carries the RECONCILE and the frames buffered behind it. If false, the
   *  RECONCILE goes once the wire is open, and the buffered frames after its RECONCILED. */
  readonly carriesReconcileInOpen: boolean
  /** Expected wait in ms for a riding frame, including the batch heartbeat hold. */
  readonly rideMs: number
  /** In ms, the heartbeat's hold on batch POSTs, which byte credit is sized to
   *  (`CreditOwner.batchHoldMs`); on the upload, and over a WebSocket, 0. */
  readonly batchHoldMs: number
  /** The current wire's link, available once the transport has created it. */
  readonly link: WireLink
  start(): void
  /** Lets the attempt under way go, opened or not, through its own socket or request: it delivers nothing, and reports
   *  nothing more. */
  cancelAttempt(): void
  hasWire(): boolean
  isConnecting(): boolean
  /** Sends a PING on this wire, as the heartbeat's send. */
  sendPing(): void
  sendFrame(frame: OutboundFrame): void
  /** Whether it takes channel `ix`'s next data frame now, after `ahead` bytes of data frames taken out to go with it.
   *  Other frames go at once. */
  takes(ix: number, ahead?: number): boolean
  /** Whether channel `ix`'s next lossy value, a frame of `bytes`, goes now: nothing of the channel waits in it, and its
   *  path takes it (`PathEstimate.takesLossy`); in batch POSTs, where a POST has room. */
  takesLossy(ix: number, bytes: number): boolean
  /** A lossy value waits for its path's room: a mark goes now unless one is in flight, as only a receipt frees room. */
  waitsForRoom(): void
  /** Bytes of the frames it was handed that haven't gone out to the network. */
  bufferedAmount(): number
  abandonActiveTransport(): void
  /** Drops the data frames of channel `ix` it holds and hasn't sent: nothing more of that channel goes. */
  dropQueued(ix: number): void
  closeAbandonedTransport(): void
  applyReconciledSettings(ctrl: ReconciledPayload): void
  /** The heartbeat of its current wire, which also tracks what the wire delivers. */
  readonly heartbeat: Heartbeat | null
  /** Liveness builds the Heartbeat and hands it over; the transport then reports to it each
   *  read that delivered. */
  attachHeartbeat(heartbeat: Heartbeat): void
  detachHeartbeat(): void
  /** Settles once the frames it was handed have left it, a PING aside, or its wire is gone. */
  drained(): Promise<void>
  /** `pageLeft`: the page left for good, which a WebSocket says in its close code. */
  dispose(reason?: 'pageLeft'): void
}

/** A channel whose want changed in this task, which it declares once. */
type DueWant = { _declareWant(): void }

/** What a session's channels send through, one connection per set of transports: it encodes each channel's frames and
 *  hands them to its send queue; the wire lifecycle, whose code loads with the first connection, carries them. */
class ClientConnection implements MuxConnection, WireLifecycleOwner {
  static getOrCreate(channel: MuxChannel, options: ClientConnectionOptions): ClientConnection {
    // `connectionKey` opts callers out of the shared connection without the server seeing it.
    const key = `${options.transports.join(',')}|${options.connectionKey ?? ''}`
    const { connections } = options.session
    let connection = connections.get(key)
    if (!connection || !connection.takesChannels) {
      connection = new ClientConnection({ options, cacheKey: key })
      connections.set(key, connection)
    }
    connection.register(channel)
    return connection
  }

  private readonly cacheKey: string
  private readonly session: Session
  private readonly options: ClientConnectionOptions
  private readonly channels = new ChannelTable()
  private readonly sendQueue = new SendQueue(this.channels)
  private nextIndex = 0
  /** Null until its code has loaded. */
  private lifecycle: WireLifecycle | null = null
  /** The transport its wire runs on now: the lifecycle replaces it on an upgrade, or a fallback to SSE. */
  private get transport(): ClientChannelTransport | undefined {
    return this.lifecycle?.transport
  }

  private constructor({ options, cacheKey }: { options: ClientConnectionOptions; cacheKey: string }) {
    this.cacheKey = cacheKey
    this.session = options.session
    this.options = options
    // React Native has a `window` without `addEventListener`.
    globalThis.addEventListener?.('pagehide', this.onPageHide)
    void this.connect()
  }

  /** What the channels send meanwhile waits in the send queue. */
  private async connect(): Promise<void> {
    let wire: typeof import('./WireLifecycle.js')
    try {
      wire = await import('./WireLifecycle.js')
    } catch (cause) {
      this.onDisposed()
      const err = new NetworkError("The code of the channels' connection couldn't be loaded", true, { cause })
      for (const { channel } of this.channels.values()) channel._onConnectionLost(err)
      return
    }
    const { options, channels, sendQueue } = this
    this.lifecycle = new wire.WireLifecycle({ owner: this, options, channels, sendQueue })
    this.lifecycle.declareRegistered()
  }

  /** A page that leaves for good ends its connection; one kept in the back/forward cache keeps it. */
  private readonly onPageHide = (event: PageTransitionEvent): void => {
    if (!event.persisted) this.lifecycle?.leave()
  }

  /** Wire indexes are u16 and never reused, so once they run out a new channel needs a fresh connection. */
  private get takesChannels(): boolean {
    return !this.lifecycle?.closed && this.nextIndex <= 0xffff
  }

  private register(channel: MuxChannel): void {
    // A new wire's RECONCILE lists closed channels too, so at the limit the oldest closed one the server has in full
    // makes way.
    if (this.channels.size === MAX_CHANNELS_PER_CONNECTION) {
      for (const record of this.channels.values()) {
        if (record.state.tag !== 'closed' || !record.state.delivered) continue
        this.sendQueue.release(record)
        break
      }
    }
    assertUsage(
      this.channels.size < MAX_CHANNELS_PER_CONNECTION,
      `Too many channels on one connection (${MAX_CHANNELS_PER_CONNECTION} max) — open another with \`connectionKey\``,
    )
    this.channels.add(this.nextIndex++, channel, new ReplayBuffer(CHANNEL_CLIENT_REPLAY_BUFFER_BYTES))
    this.lifecycle?.registered(channel)
  }

  /** The next `getOrCreate` opens a fresh connection; one that already replaced this one stays cached. */
  onDisposed(): void {
    globalThis.removeEventListener?.('pagehide', this.onPageHide)
    const { connections } = this.session
    if (connections.get(this.cacheKey) === this) connections.delete(this.cacheKey)
  }

  /** How long the page waits for a server that went away: until the pong deadline, then `reconnectTimeout` more. */
  reconnectWindow(): number {
    if (this.lifecycle !== null) return this.lifecycle.reconnectWindow()
    const [transport] = this.options.transports
    assert(transport !== undefined)
    return reconnectWindowOf(CHANNEL_PING_INTERVAL_MS, CHANNEL_RECONNECT_TIMEOUT_MS, transport)
  }

  /** Called once the channel sends nothing more. */
  unregister(channel: MuxChannel): void {
    this.wantSettled(channel)
    const record = this.channels.of(channel)
    if (record === undefined) return
    if (this.transport?.hasWire()) this.transport.link.ingress.forget(record.ix)
    this.channels.close(record)
    this.lifecycle?.startTtlIfIdle()
  }

  serverEnded(channel: MuxChannel): void {
    assert(this.lifecycle !== null)
    this.lifecycle.serverEnded(channel)
  }

  /** Encodes `data` with `encodeFrame` at the next seq and only then takes the seq, so a refused frame uses none.
   *  `onQueued` runs before the wire has the frame. Returns its seq and bytes, or null once the channel sends nothing
   *  more. */
  sendSequenced<T>(
    channel: MuxChannel,
    kind: 'data' | 'ack',
    encodeFrame: SequencedEncoder<T>,
    data: T,
    onQueued?: (seq: number) => void,
  ): { seq: number; byteLength: number } | null {
    this.session.declareWantsDue()
    return this.sendQueue.sendSequenced(channel, kind, ({ ix }, seq) => encodeFrame(ix, data, seq), onQueued)
  }

  replaceWaiting<T>(channel: MuxChannel, seq: number, encodeFrame: SequencedEncoder<T>, data: T): number | null {
    return this.sendQueue.replaceWaiting(channel, seq, ({ ix }, at) => encodeFrame(ix, data, at))
  }

  assertFits(channel: MuxChannel, bytes: number): void {
    this.sendQueue.assertFits(channel, bytes)
  }

  lossyPath(channel: MuxChannel): LossyPath | null {
    return this.sendQueue.lossyPath(channel)
  }

  sendAckRes(channel: MuxChannel, ackedSeq: number, result: string, status: AckResultStatus = ACK_STATUS.OK): void {
    const lastSeq = this.channels.of(channel)?.lastSeq
    const sent = this.sendQueue.sendSequenced(channel, 'ack', ({ ix }, seq) => {
      const frame = encode.ackRes(ix, seq, ackedSeq, result, status)
      const maxFrameBytes = this.sendQueue.maxFrameBytesOf(channel)
      if (frame.byteLength <= maxFrameBytes) return frame
      // The server ends any wire a larger frame arrives on, so the awaiting send gets an error answer instead.
      const error = `Channel ack answer too large: ${frame.byteLength} bytes encoded, the server accepts ${maxFrameBytes} at most`
      return encode.ackRes(ix, seq, ackedSeq, error, ACK_STATUS.ERROR)
    })
    if (sent !== null && ackedSeq === lastSeq) channel._attach.receiveCredit.answered()
  }

  abortReasonLimit(channel: MuxChannel): AbortReasonLimit {
    return {
      max: this.sendQueue.maxFrameBytesOf(channel),
      bytesOf: (serialized) => HEADER + utf8ByteLength(serialized),
      what: 'the server accepts in one frame',
    }
  }

  /** Sequenced like data, as CLOSE and CLOSE_ACK are, so a closing frame lost with a dead wire is replayed. */
  sendAbort(channel: MuxChannel, abortValue: string, inPlaceOf?: number): void {
    const abortAt: FrameAt = ({ ix }, seq) => encode.abort(ix, abortValue, seq)
    if (inPlaceOf !== undefined && this.sendQueue.replaceHeld(channel, inPlaceOf, abortAt)) return
    this.sendQueue.sendSequenced(channel, 'control', abortAt)
  }

  sendCloseRequest(channel: MuxChannel, timeoutMs: number): void {
    this.sendQueue.sendSequenced(channel, 'control', ({ ix }, seq) => encode.close(ix, timeoutMs, seq))
  }

  sendCloseAck(channel: MuxChannel): void {
    this.sendQueue.sendSequenced(channel, 'control', ({ ix, lastSeq }, seq) => encode.closeAck(ix, lastSeq, seq))
  }

  sendCloseDone(channel: MuxChannel): void {
    this.sendQueue.sendSequenced(channel, 'control', ({ ix, lastSeq }, seq) => encode.closeDone(ix, lastSeq, seq))
  }

  sendCloseTimedOut(channel: MuxChannel): void {
    this.sendQueue.sendSequenced(channel, 'control', ({ ix }, seq) =>
      encode.error(ix, WIRE_ERROR_CODE.CLOSE_TIMED_OUT, seq),
    )
  }

  /** A wire's RECEIPTs carry its channels' grants; with none, the next wire's attach grants anew. */
  grant(channel: MuxChannel, limits: () => { byteLimit: number; msgLimit: number }, urgency: Urgency): void {
    const record = this.channels.of(channel)
    assert(record !== undefined)
    if (!this.transport?.hasWire()) return
    const row = () => ({ ix: record.ix, lastSeq: record.lastSeq >>> 0, ...limits() })
    this.transport.link.ingress.grant(record.ix, row, urgency)
  }

  demand(channel: MuxChannel, starved: () => number): void {
    const record = this.channels.of(channel)
    if (record === undefined || !this.transport?.hasWire()) return
    this.transport.link.demands.add(record.ix, starved, () => record.replay.hasUnhanded)
  }

  rideMs(): number {
    return this.transport?.rideMs ?? 0
  }

  batchHoldMs(): number {
    return this.transport?.batchHoldMs ?? 0
  }

  bufferedAmount(): number {
    return (this.transport?.bufferedAmount() ?? 0) + this.sendQueue.waitingBytes
  }

  sendWant(channel: MuxChannel, want: Want): void {
    this.sendQueue.sendUnsequenced(channel, 'control', ({ ix }) => encode.want(ix, want))
    this.session.wanting.add(channel)
  }

  wantDue(channel: DueWant): void {
    this.session.wantDue(channel)
  }

  wantSettled(channel: MuxChannel): void {
    this.session.wanting.delete(channel)
  }
}
