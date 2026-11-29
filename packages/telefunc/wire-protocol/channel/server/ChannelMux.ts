export { CHANNEL_MUX, ChannelMux, getChannelMux, hostLocal }
export type { Fault, WireEntry, ReconcileOutcome, ServerEnd, ServerTransport, SessionHold, Wire, WireClose }

import { assert } from '../../../utils/assert.js'
import { getGlobalObject } from '../../../utils/getGlobalObject.js'
import { getAdapterMaxFrameBytes, getChannelConfig, isWebSocketEnabled } from '../../../node/server/serverConfig.js'
import { DeadlineTimer } from '../DeadlineTimer.js'
import { getRawContext } from '../../../node/server/context/context.js'
import { getOrCreate } from '../../../utils/getOrCreate.js'
import { handleTelefunctionBug } from '../../../node/server/runTelefunc/validateTelefunctionError.js'
import {
  CREDIT_MSG_WINDOW_MAX,
  CREDIT_WINDOW_MAX_BYTES,
  MAX_CHANNELS_PER_CONNECTION,
  WIRE_MAX_RAW_FRAME_BYTES,
  WIRE_RECV_BACKLOG_BASE_BYTES,
  WIRE_RECV_BACKLOG_BASE_FRAMES,
  CHANNEL_TRANSPORT,
  type ChannelTransport,
  type ChannelTransports,
} from '../../constants.js'
import { channelOf, decodeClientFrame, encode, isOneFrame, messageFrames, tookOf, withTook } from '../../wire/frame.js'
import { HEADER, SEQ_OFFSET, readTag, readU16, readU32 } from '../../wire/header.js'
import { TAG, isWireCtrlTag } from '../../wire/tags.js'
import { keptEndWindowOf, pingDeadline } from '../../wire/pingDeadline.js'
import { getSessionToken } from '../../wire/requestKind.js'
import { ProtocolViolationError, assertProtocol } from '../../wire/protocolViolation.js'
import { frameRefusal, type Refusal } from '../../refusal.js'
import { ChannelPageLeftError } from '../channelErrors.js'
import { END_CAUSE, type FrameRefusalCause, type SessionCause } from '../endCause.js'
import type { ChannelFrame, PingEntry, PongEntry } from '../../wire/frame.js'
import { WIRE_MAX_CTRL_FRAME_BYTES, isChannelId } from '../../wire/payloads.js'
import type {
  BarrierPayload,
  CallWant,
  PreparePayload,
  ReconcileOpenEntry,
  ReconcilePayload,
} from '../../wire/payloads.js'
import { IndexedPeer } from './ServerReplay.js'
import type { BufferedWireQueue } from '../../flowControl/server/waitingPublishes.js'
import { Deliveries } from '../../flowControl/Deliveries.js'
import { creditWindowOf } from '../../flowControl/credit.js'
import { WireSender, type WireSenderOwner } from './WireSender.js'
import { EndedChannels } from './EndedChannels.js'
import { UpgradeStages, type UpgradeStagesOwner } from './UpgradeStages.js'
import { SessionRegistry, type ChannelHandle, type Session } from './SessionRegistry.js'
import { AwaitedChannels, RegistrationWaits, type AwaitedChannel, type RecvBacklog } from './AwaitedChannels.js'
import type { ServerChannel } from './ServerChannel.js'
import { UploadChain, parsePageLeftUploadIndex, type UploadChainOwner } from './UploadChain.js'

/** Opaque handle supplied by the transport. */
type Wire = unknown

type ServerTransport<TWire> = {
  /** Stable per-wire id, or `null` for transports that don't multiplex client→server
   *  traffic across requests (WebSocket: every frame already lands on the same socket). */
  getConnId(wire: TWire): string | null
  sendNow(wire: TWire, frame: Uint8Array<ArrayBuffer>): void
  /** The transport determines the wire's ping deadline. */
  type: ChannelTransport
  /** True if the runtime keeps a copy of each message it's handed, as Bun, Deno and workerd do: Node keeps the bytes. */
  copiesOnSend?: boolean
  /** Bytes of sent frames still in the wire, never undercounted; `undefined` if the runtime can't tell. */
  bufferedAmount(wire: TWire): number | undefined
  /** The part of `bufferedAmount` a frame sent now waits behind, where it can pass the rest (SSE). Without this
   *  method, a frame waits behind all of `bufferedAmount`. */
  queuedAhead?(wire: TWire): number | undefined
  /** Closes the transport after the mux removes the wire. `held` is its last session, if any. */
  close(wire: TWire, end: ServerEnd, held: SessionHold | null): void
} & (
  | {
      /** True if the peer gets a message only once all of it has arrived, as on a WebSocket (see `pieces.ts`). */
      wholeMessages: true
    }
  | {
      wholeMessages: false
      /** What the wire holds back for its page. */
      queueOf(wire: TWire): BufferedWireQueue
    }
)

/** A transient loss or a terminal refusal carried by the transport's close signal. */
type ServerEnd = { how: Exclude<WireClose, 'pageLeft'>; refusal: Refusal | null; fromUpload?: true }

/** The scope and cause of a failure the server must handle on a wire. */
type Fault =
  /** A refused channel frame. An unknown index escalates the fault to the session. */
  | { scope: 'channel'; ix: number | undefined; cause: FrameRefusalCause; wire: 'kept' | 'loss' }
  /** A terminal fault for all channels in the session. */
  | { scope: 'session'; cause: SessionCause }
  /** The wire is lost: its channels wait `reconnectTimeout` for their page. */
  | { scope: 'loss'; fromUpload?: true }

/** The result used to send RECONCILED after a RECONCILE or BARRIER. */
type ReconcileOutcome = {
  sessionId: string
  /** Each `lastSeq` is read as the RECONCILED goes out, so it counts what was dispatched before then. */
  attached: ChannelHandle[]
  /** The wire a barrier retired, which gets its FIN once this RECONCILED went out; null except on an SSE→WS upgrade. */
  retiredWire: Wire | null
  /** The wire this RECONCILED belongs on — a barrier reconciles the staged WS, not the sender. */
  deliverTo: Wire
  upgradeId?: string
}

function retargetToProbe(err: unknown, probe: Wire): unknown {
  if (!(err instanceof ProtocolViolationError) || err.target !== undefined) return err
  return new ProtocolViolationError(err.message, probe)
}

type MuxServerOptions = {
  reconnectTimeout: number
  idleTimeout: number
  pingInterval: number
  creditWindow: number
  connectTtl: number
  sseFlushThrottle: number
  ssePostIdleFlushDelay: number
  transports: ChannelTransports
  transportsWithoutWs: ChannelTransports
}

/** How a wire closed: lost (its page may reconnect), its page left for good, or ended for good by the server for a
 *  session cause, which each channel of the session ends with. */
type WireClose = 'transient' | 'pageLeft' | SessionCause

/** A wire's session ID and connection attempt. */
type UploadDispatch = { immediate: Promise<unknown>[]; sendReconciledInline: true }

type SessionHold = { sessionId: string; attempt: number }

type DetachReason = WireClose | 'recoveryFailed'

type WireState = {
  pingTimer: DeadlineTimer
  /** When the wire last delivered a frame, or the ping deadline was last set. */
  lastReceivedAt: number
  /** Each frame, piece and announcement the wire delivered. */
  deliveries: Deliveries
  /** When the last PONG went out. */
  pongedAt: number
  recvChain: Promise<unknown> | null
  /** A message can complete at most one RECONCILE or BARRIER. */
  messageReconcile: Promise<ReconcileOutcome | null> | null
  recvBacklog: RecvBacklog
  awaited: AwaitedChannels
  /** Channels attaching in this turn, before its session holds them: what they send counts in the headroom too. */
  attaching: Set<ServerChannel>
}

type WireEntry = {
  wire: Wire
  state: WireState
  transport: ServerTransport<unknown>
  /** One per wire: the peers of every reconcile on this wire share it. */
  sender: WireSender
  /** The session this wire can act for, or null before it claims one or after it loses ownership. */
  holds: Session | null
  /** Close reason, or null while open. Queued receives check it before dispatch. */
  closed: WireClose | null
  uploads: UploadChain | null
  drainingPageLeft: boolean
}

/** The context key of a server that hosts its own channels: a Cloudflare session DO's end with it. */
const CHANNEL_MUX = Symbol.for('telefunc.channelMux')

function getChannelMux(): ChannelMux {
  // A context's keys are symbols each adapter types itself: `Context` types every value `unknown`.
  return (getRawContext()?.[CHANNEL_MUX] as ChannelMux | undefined) ?? getGlobals().mux
}

/** One value per host: one per process on Node/Bun/Deno, one per session Durable Object on Cloudflare. */
function hostLocal<T>(key: symbol, init: (host: { id: string | null }) => T): T {
  const mux = getChannelMux()
  // `hostLocals` holds each value under its own key, a type a `Map` can't tie to its key.
  return getOrCreate(mux.hostLocals, key, () => init({ id: mux.hostId })) as T
}

type ChannelMuxOptions = { hostId?: string }

/** The server's channel kernel: it owns the channels, the sessions and each wire's state. Transports report a wire
 *  through `onWireOpen` and name it by identity from then on; a deployment with several instances relies on sticky
 *  sessions at its load balancer. */
class ChannelMux implements WireSenderOwner, UpgradeStagesOwner, UploadChainOwner {
  /** Its session Durable Object's id on Cloudflare, else null. */
  readonly hostId: string | null
  readonly hostLocals = new Map<symbol, unknown>()
  /** Only calls from the session that carried a channel can change what its page wants. */
  private readonly channels = new Map<string, { channel: ServerChannel; session?: string }>()
  /** The channels a reconcile named before they registered, which `registerChannel` attaches. */
  private readonly registrationWaits = new RegistrationWaits()
  private readonly sessions = new SessionRegistry({
    retiredLeavesAt: () =>
      performance.now() + keptEndWindowOf(this.options.pingInterval, this.options.reconnectTimeout),
  })
  private readonly wires = new Map<unknown, WireEntry>()
  private uploadChains: Map<string, UploadChain> | null = null
  /** Reverse index for transports with a stable connId (SSE). Lets data POSTs locate the
   *  live stream wire, and catches a duplicate-connId reconnect racing teardown. */
  private readonly wiresByConnId = new Map<string, Wire>()
  /** The SSE→WS upgrades staged on probe WebSockets. */
  private readonly stages = new UpgradeStages({ owner: this })
  private readonly ended = new EndedChannels({
    onRelease: (channel) => {
      this.unregisterChannel(channel.id)
      channel._release()
    },
  })

  /** Resolved lazily so the mux can be constructed at module-load (the globalObject factory
   *  runs before `serverConfig` is initialized). */
  private resolvedOptions: MuxServerOptions | null = null

  constructor({ hostId }: ChannelMuxOptions = {}) {
    this.hostId = hostId ?? null
  }

  private get options(): MuxServerOptions {
    return (this.resolvedOptions ??= resolveMuxServerOptions())
  }

  /** Exposed for transport-level race timers (SSE's `waitForWire`). */
  get connectTtl(): number {
    return this.options.connectTtl
  }

  /** Bounds how long SSE can read a request body after its wire closes. */
  get pingInterval(): number {
    return this.options.pingInterval
  }

  get reconnectTimeout(): number {
    return this.options.reconnectTimeout
  }

  // ── Channel registry ──────────────────────────────────────────

  /** Makes a channel available for the client to attach. */
  registerChannel(channel: ServerChannel<any, any>, request?: Request): void {
    // Track the channel before attaching any waiter because `onOpen` can close it.
    channel._registerChannel(this, request)
    const session = request && getSessionToken(request)
    this.channels.set(channel.id, { channel, session })
    // Keep an ended channel available for its client to attach and read the outcome.
    if (channel._phase === 'ended') this.ended.keep(channel, this.options.reconnectTimeout)
    for (const awaited of this.registrationWaits.take(channel.id)) {
      if (this.registrationWaits.stop(awaited)) this.attachAwaited(awaited, channel)
    }
  }

  /** Applies this session's subscription changes and waits for them to take effect or for the channels to close. */
  applyCallWants(call: Request, wants: CallWant[]): Promise<unknown> | undefined {
    const session = getSessionToken(call)
    const pending: Promise<void>[] = []
    for (const want of wants) {
      const entry = this.channels.get(want.channel)
      if (!entry || session === undefined || entry.session !== session) continue
      const inEffect = entry.channel._applyCallWant(want, call.signal, this.options.connectTtl)
      if (inEffect) pending.push(inEffect)
    }
    return pending.length === 0 ? undefined : Promise.all(pending)
  }

  private unregisterChannel(channelId: string): void {
    this.channels.delete(channelId)
    this.sessions.removeChannel(channelId)
  }

  /** Keeps an ended channel attachable while its client still needs to read the outcome. */
  onChannelEnded(
    channel: ServerChannel<any, any>,
    { keep, pageAttached }: { keep: boolean; pageAttached: boolean },
  ): void {
    // Kept until its page needs nothing more from it, leaves, or stays away for `reconnectTimeout`.
    if (keep) this.ended.keep(channel, pageAttached ? null : this.options.reconnectTimeout)
    else this.unregisterChannel(channel.id)
  }

  /** Lets go of the ended channel `id`, kept for its page, where the memory ledger needs the room. */
  letGoEnded(id: string): void {
    const channel = this.channels.get(id)?.channel
    assert(channel)
    this.ended.release(channel)
  }

  // ── Wire lifecycle (transport-facing) ───────────────────────────────

  onWireOpen<TWire>(wire: TWire, transport: ServerTransport<TWire>, uploadChain?: { home?: string }): void {
    const recvBacklog = { bytes: 0, frames: 0 }
    const deliveries = new Deliveries()
    const attaching = new Set<ServerChannel>()
    const entry: WireEntry = {
      wire,
      state: {
        pingTimer: new DeadlineTimer({ unref: true }),
        lastReceivedAt: 0,
        deliveries,
        pongedAt: performance.now(),
        recvChain: null,
        messageReconcile: null,
        recvBacklog,
        awaited: new AwaitedChannels({ backlog: recvBacklog, waits: this.registrationWaits }),
        attaching,
      },
      transport: transport as ServerTransport<unknown>,
      sender: new WireSender({
        owner: this,
        wire,
        transport: transport as ServerTransport<unknown>,
        pingInterval: this.options.pingInterval,
        sseFlushThrottle: this.options.sseFlushThrottle,
        deliveries,
        heldChannels: () => entry.holds?.channels,
        attaching,
        onPastBacklog: () => this.endFault(wire, { scope: 'session', cause: 'sendBudget' }),
      }),
      holds: null,
      closed: null,
      uploads: null,
      drainingPageLeft: false,
    }
    if (
      uploadChain !== undefined &&
      transport.type === CHANNEL_TRANSPORT.WS &&
      this.options.transports.includes(CHANNEL_TRANSPORT.SSE)
    ) {
      const uploads = new UploadChain({
        wire,
        owner: this,
        preFinTimeoutMs: 3 * this.pingInterval,
        home: uploadChain.home,
      })
      entry.uploads = uploads
      this.uploadChains ??= new Map()
      this.uploadChains.set(uploads.id, uploads)
    }
    this.wires.set(wire, entry)
    const connId = transport.getConnId(wire)
    if (connId !== null) this.wiresByConnId.set(connId, wire)
    this.resetPingTimer(entry)
  }

  async onWireMessage(wire: Wire, rawFrame: Uint8Array<ArrayBuffer>): Promise<void> {
    const entry = this.wires.get(wire)
    if (entry === undefined) return
    const { uploads } = entry
    if (uploads !== null) {
      if (uploads.socketEnded) return this.terminateWire(wire)
      if (readTag(rawFrame) === TAG.FIN) {
        if (rawFrame.byteLength !== HEADER || readU16(rawFrame, 1) !== 0 || readU32(rawFrame, SEQ_OFFSET) !== 0)
          return this.terminateWire(wire)
        if (uploads.isPreFinRetired) return this.endFault(wire, { scope: 'loss' })
        if (!uploads.uploadZeroAdmitted) return this.terminateWire(wire)
        uploads.onSocketFin()
        return
      }
    }
    const outcome = await this.dispatchMessage(entry, rawFrame)
    if (outcome) this.sendReconciled(outcome)
  }

  onUploadMessage(wire: Wire, message: Uint8Array<ArrayBuffer>): Promise<unknown> | null {
    const entry = this.wires.get(wire)
    if (entry === undefined) return null
    const immediate: Promise<unknown>[] = []
    void this.dispatchMessage(entry, message, { immediate, sendReconciledInline: true }).catch(handleTelefunctionBug)
    if (immediate.length === 0) return null
    return immediate.length === 1 ? (immediate[0] ?? null) : Promise.allSettled(immediate)
  }

  uploadChain(id: string): UploadChain | undefined {
    return this.uploadChains?.get(id)
  }

  canReply(wire: Wire): boolean {
    const entry = this.wires.get(wire)
    return entry !== undefined && entry.closed === null && !entry.drainingPageLeft && entry.sender.isOpen
  }

  isWireClosed(wire: Wire): boolean {
    return this.wires.get(wire)?.closed !== null
  }

  captureRecvTail(wire: Wire): Promise<unknown> | null {
    return this.wires.get(wire)?.state.recvChain ?? null
  }

  acknowledgeUpload(wire: Wire, index: number): void {
    this.wires.get(wire)?.sender.send(encode.streamRequestOpenAck(index))
  }

  onPreFinRetired(wire: Wire, chain: UploadChain): void {
    if (this.wires.get(wire)?.uploads === chain) this.removeUploadChain(chain)
  }

  private removeUploadChain(chain: UploadChain): void {
    if (this.uploadChains?.get(chain.id) === chain) this.uploadChains.delete(chain.id)
  }

  sendReconciled(outcome: ReconcileOutcome): void {
    const entry = this.wires.get(outcome.deliverTo)
    if (entry) {
      entry.sender.sendReconciled(
        encode.reconciled({
          upgradeId: outcome.upgradeId,
          sessionId: outcome.sessionId,
          open: outcome.attached.map((h) => ({ ix: h.ix, lastSeq: h.channel._lastClientSeq })),
          reconnectTimeout: this.options.reconnectTimeout,
          idleTimeout: this.options.idleTimeout,
          pingInterval: this.options.pingInterval,
          maxFrameBytes: getAdapterMaxFrameBytes() ?? WIRE_MAX_RAW_FRAME_BYTES,
          creditWindow: this.options.creditWindow,
          sseFlushThrottle: this.options.sseFlushThrottle,
          ssePostIdleFlushDelay: this.options.ssePostIdleFlushDelay,
          transports: isWebSocketEnabled() ? this.options.transports : this.options.transportsWithoutWs,
          ...(entry.uploads === null ? {} : { uploadChain: { id: entry.uploads.id, home: entry.uploads.home } }),
        }),
      )
    }
    for (const { channel } of outcome.attached) channel._confirmWant()
    // Sends are sync, so the FIN can't pass anything on the new wire.
    if (outcome.retiredWire !== null) this.wires.get(outcome.retiredWire)?.sender.send(encode.fin())
  }

  /** The wire's socket sent what it held: what the ledger holds for the wire and the socket no longer holds goes. */
  onWireDrain(wire: Wire): void {
    this.wires.get(wire)?.sender.rebalanceMemory()
  }

  /** The wire's transport saw it close: the mux forgets it. Returns the session the wire held, if it held one. */
  onWireClosed(wire: Wire, reason: WireClose, closeReason?: string): SessionHold | undefined {
    const entry = this.wires.get(wire)
    if (!entry || entry.drainingPageLeft) return undefined
    if (reason === 'pageLeft' && entry.uploads?.socketEnded) {
      const finalIndex = parsePageLeftUploadIndex(closeReason)
      const next = entry.uploads.nextAdmissible
      const maxIndex = finalIndex === undefined ? next - 1 : Math.min(finalIndex, next)
      if (entry.uploads.needsDrain(maxIndex) || entry.state.recvChain !== null) {
        entry.drainingPageLeft = true
        entry.state.pingTimer.disarm()
        entry.sender.close('dropped')
        void this.finishPageLeftDrain(entry, entry.uploads, maxIndex)
        return undefined
      }
    }
    const held = this.decideClose(entry, reason)
    this.dispose(entry, reason)
    return held ?? undefined
  }

  private async finishPageLeftDrain(entry: WireEntry, uploads: UploadChain, maxIndex: number): Promise<void> {
    try {
      await uploads.drainForPageLeft(maxIndex, performance.now() + this.pingDeadlineOf(entry))
    } finally {
      this.endPageLeftDrain(entry)
    }
  }

  private endPageLeftDrain(entry: WireEntry): void {
    if (entry.closed !== null) return
    this.decideClose(entry, 'pageLeft')
    this.dispose(entry, 'pageLeft')
  }

  /** The one close the server decides on a wire, as `end` says, the only caller of `transport.close`. The mux forgets
   *  the wire first, so a later decision, its sender's included, finds nothing; the transport then gets the channels'
   *  ends its sender kept, and ends it; what the wire held goes last, once its bytes were handed, and also where the
   *  transport throws. */
  private closeWire(entry: WireEntry, end: ServerEnd): void {
    if (this.wires.get(entry.wire) !== entry) return
    const held = this.decideClose(entry, end.how)
    try {
      entry.sender.handLastEnds()
      entry.transport.close(entry.wire, end, held)
    } finally {
      this.dispose(entry, end.how)
    }
  }

  /** The wire is closed, as `reason` says: it leaves the mux's indexes. Returns the session it held, read before the
   *  wire releases it. */
  private decideClose(entry: WireEntry, reason: WireClose): SessionHold | null {
    const { wire } = entry
    entry.closed = reason
    this.wires.delete(wire)
    if (entry.uploads !== null) this.removeUploadChain(entry.uploads)
    const connId = entry.transport.getConnId(wire)
    // Identity-equality guards against deleting a *replacement* wire's entry when
    // a duplicate-connId reconnect raced the old wire's teardown.
    if (connId !== null && this.wiresByConnId.get(connId) === wire) {
      this.wiresByConnId.delete(connId)
    }
    const session = entry.holds
    // The wire that holds a session is the page's newest to take it, so its number is the session's highest.
    return session === null ? null : { sessionId: session.id, attempt: session.high }
  }

  /** Releases timer, receive, send and upgrade state before detaching the closed wire's channels. */
  private dispose(entry: WireEntry, reason: WireClose): void {
    const { wire } = entry
    entry.state.pingTimer.disarm()
    entry.state.awaited.stop()
    entry.sender.close()
    entry.uploads?.close(this.pingDeadlineOf(entry))
    this.stages.clear(wire)
    // A wire that holds no session speaks for no channel: its page's channels are another wire's, or none.
    const session = entry.holds
    if (session === null) return
    const stagedProbe = this.stages.probeFor(session.id)
    this.releaseSession(entry)
    // Channels survive a transient close (`_onPeerDisconnect`'s reconnectTimeout grace); the others end them.
    this.detachSession(session, reason)
    if (stagedProbe !== undefined) this.stages.abandon(stagedProbe)
  }

  /** Ends a departed page's session if its wire still has the newest connection attempt. */
  endSession(hold: SessionHold): void {
    const session = this.sessions.get(hold.sessionId)
    if (session === undefined || session.holder !== null || session.high !== hold.attempt) return
    this.detachSession(session, 'pageLeft')
  }

  /** SSE data POST: resolve the stream wire by its stable connId. Undefined when the
   *  wire hasn't reconciled yet or has already torn down. */
  getWireByConnId<TWire>(connId: string): TWire | undefined {
    return this.wiresByConnId.get(connId) as TWire | undefined
  }

  // ── Inbound dispatch ────────────────────────────────────────────────

  /** As `onWireMessage`, but a RECONCILE's or BARRIER's outcome is returned for the caller to send: SSE sends the
   *  RECONCILED once the stream it answers is open. */
  dispatchWireMessage(wire: Wire, rawFrame: Uint8Array<ArrayBuffer>): Promise<ReconcileOutcome | null> {
    const entry = this.wires.get(wire)
    return entry === undefined ? Promise.resolve(null) : this.dispatchMessage(entry, rawFrame)
  }

  private dispatchMessage(
    entry: WireEntry,
    rawFrame: Uint8Array<ArrayBuffer>,
    upload?: UploadDispatch,
  ): Promise<ReconcileOutcome | null> {
    entry.state.messageReconcile = null
    try {
      if (isOneFrame(rawFrame)) return this.dispatchFrame(entry, rawFrame, 'alone', upload)
      // Every frame but the last arrives riding.
      assertProtocol(entry.sender.pieces, 'frames in one message on a wire that takes no pieces')
      const frames = messageFrames(rawFrame)
      let next = frames.next()
      while (!next.done && entry.closed === null) {
        const frame = next.value
        next = frames.next()
        void this.dispatchFrame(entry, frame, next.done ? 'alone' : 'riding', upload)
      }
    } catch (err) {
      if (!(err instanceof ProtocolViolationError)) throw err
      this.terminateWire(entry.wire)
    }
    // Whichever frame completed it, a piece of it too.
    return entry.state.messageReconcile ?? Promise.resolve(null)
  }

  /** PING and PIECES_ACK skip the recv chain, which would tie liveness to its slowest handler. */
  private dispatchFrame(
    entry: WireEntry,
    rawFrame: Uint8Array<ArrayBuffer>,
    arrival: 'alone' | 'riding' | 'pieced',
    upload?: UploadDispatch,
  ): Promise<ReconcileOutcome | null> {
    const { state } = entry
    const byteLength = rawFrame.byteLength
    const over = this.overBudget(entry, rawFrame)
    if (over !== null) {
      this.endFault(
        entry.wire,
        over === 'frame'
          ? { scope: 'channel', ix: channelOf(rawFrame), cause: 'frameOverLimit', wire: 'loss' }
          : { scope: 'session', cause: 'receiveBudget' },
      )
      return Promise.resolve(null)
    }
    const tag = readTag(rawFrame)
    if (tag === TAG.PIECE) return this.receivePiece(entry, rawFrame, upload)
    if (tag === TAG.ANNOUNCE) return this.receiveAnnounce(entry, rawFrame)
    const now = performance.now()
    if (arrival !== 'pieced') {
      entry.sender.pieces?.receiver.arrived(tag as number, byteLength, now, arrival)
      state.deliveries.note(now, byteLength)
    }
    state.recvBacklog.bytes += byteLength
    state.recvBacklog.frames++
    // Read now, as the frame arrives: it is handled only after the frames before it, when later ones may have arrived.
    const delivery = state.deliveries.last
    state.lastReceivedAt = now
    const exec = (): Promise<ReconcileOutcome | null> => this.runInboundTurn(entry, rawFrame, byteLength, delivery)
    if (tag === TAG.PING || tag === TAG.PIECES_ACK) {
      const work = exec()
      upload?.immediate.push(work)
      return work
    }
    if (tag !== TAG.RECONCILE && tag !== TAG.BARRIER) {
      this.answerArrival(entry)
      return this.chainRecv(entry, exec)
    }
    // Each one owes a RECONCILED, and a page has one out at a time.
    assertProtocol(state.messageReconcile === null, 'a second RECONCILE or BARRIER in one message')
    const turn = upload?.sendReconciledInline
      ? async () => {
          const outcome = await exec()
          try {
            if (outcome !== null) this.sendReconciled(outcome)
          } catch (err) {
            handleTelefunctionBug(err)
            this.endFault(entry.wire, { scope: 'loss' })
          }
          return null
        }
      : exec
    if (tag === TAG.BARRIER) {
      this.answerArrival(entry)
      state.messageReconcile = this.chainRecv(entry, turn)
      return state.messageReconcile
    }
    this.answerArrival(entry)
    if (entry.sender.pieces) {
      const receipt = encode.reconcileTaken()
      // A RECONCILE waiting behind other frames starts its reply deadline on its own receipt.
      if (state.recvChain !== null) entry.sender.send(receipt)
      else entry.sender.carry(receipt)
    }
    state.messageReconcile = this.chainRecv(entry, turn)
    return state.messageReconcile
  }

  /** The frame a piece completes is dispatched as one that came whole. */
  private receivePiece(
    entry: WireEntry,
    rawFrame: Uint8Array<ArrayBuffer>,
    upload?: UploadDispatch,
  ): Promise<ReconcileOutcome | null> {
    const { state } = entry
    const now = performance.now()
    state.lastReceivedAt = now
    state.deliveries.note(now, rawFrame.byteLength)
    this.answerArrival(entry)
    const piece = decodeClientFrame(rawFrame, WIRE_MAX_CTRL_FRAME_BYTES)
    assert(piece.tag === TAG.PIECE)
    assertProtocol(entry.sender.pieces, 'PIECE on a wire that takes no pieces')
    // Pieces let a frame exceed the runtime's limit on one message, so its total is checked against that limit here.
    const cap = getAdapterMaxFrameBytes() ?? WIRE_MAX_RAW_FRAME_BYTES
    assertProtocol(piece.total <= cap, 'PIECE of a frame over the cap')
    const { receiver } = entry.sender.pieces
    const heldBefore = receiver.held
    const frame = receiver.add(piece.total, piece.piece, now)
    // The part of a frame the receiver holds counts in the recv backlog, as the whole frame will.
    state.recvBacklog.bytes += receiver.held - heldBefore
    const wasHeld = heldBefore > 0
    const isHeld = receiver.held > 0
    if (wasHeld !== isHeld) state.recvBacklog.frames += isHeld ? 1 : -1
    if (frame === null) return Promise.resolve(null)
    return this.dispatchFrame(entry, frame, 'pieced', upload)
  }

  private receiveAnnounce(entry: WireEntry, rawFrame: Uint8Array<ArrayBuffer>): Promise<ReconcileOutcome | null> {
    const now = performance.now()
    entry.state.lastReceivedAt = now
    entry.state.deliveries.note(now, rawFrame.byteLength)
    const announce = decodeClientFrame(rawFrame, WIRE_MAX_CTRL_FRAME_BYTES)
    assert(announce.tag === TAG.ANNOUNCE)
    assertProtocol(entry.sender.pieces, 'ANNOUNCE on a wire that takes no pieces')
    entry.sender.pieces.receiver.announce(announce.bytes, now, announce.floor)
    return Promise.resolve(null)
  }

  /** Bytes reached `wire`: while a frame takes longer than the ping deadline to arrive, they show the wire is alive. */
  onWireBytes(wire: Wire): void {
    const entry = this.wires.get(wire)
    if (!entry) return
    entry.state.lastReceivedAt = performance.now()
    this.answerArrival(entry)
  }

  /** A wire whose bytes keep arriving gets a PONG each ping interval, as its PING may wait behind an upload. */
  private answerArrival(entry: WireEntry): void {
    if (performance.now() - entry.state.pongedAt >= this.options.pingInterval) this.pong(entry, [])
  }

  /** Checks message and receive-backlog limits before accepting the frame. */
  private overBudget(entry: WireEntry, rawFrame: Uint8Array<ArrayBuffer>): 'frame' | 'backlog' | null {
    const tag = readTag(rawFrame)
    const maxFrameBytes = isWireCtrlTag(tag) && tag !== TAG.PIECE ? WIRE_MAX_CTRL_FRAME_BYTES : WIRE_MAX_RAW_FRAME_BYTES
    const byteLength = rawFrame.byteLength
    if (byteLength > maxFrameBytes) return 'frame'
    const { state } = entry
    const backlogBytes = state.recvBacklog.bytes + byteLength
    const backlogFrames = state.recvBacklog.frames
    if (backlogBytes <= WIRE_RECV_BACKLOG_BASE_BYTES && backlogFrames < WIRE_RECV_BACKLOG_BASE_FRAMES) return null
    const channels = entry.holds?.channels.size ?? 0
    const over =
      backlogBytes > WIRE_RECV_BACKLOG_BASE_BYTES + channels * CREDIT_WINDOW_MAX_BYTES ||
      backlogFrames >= WIRE_RECV_BACKLOG_BASE_FRAMES + channels * CREDIT_MSG_WINDOW_MAX
    return over ? 'backlog' : null
  }

  private async runInboundTurn(
    entry: WireEntry,
    rawFrame: Uint8Array<ArrayBuffer>,
    byteLength: number,
    delivery: number,
  ): Promise<ReconcileOutcome | null> {
    try {
      entry.state.deliveries.handle(delivery)
      // A turn queued on a wire that closed since takes nothing: the close dealt with what the wire held, and what the
      // frame names the page names again on its next wire. Once the wire ended its session, the page names its channels
      // on no other wire, and those a RECONCILE queued behind that end names end with its cause.
      if (entry.closed !== null) {
        if (entry.closed !== 'transient' && entry.closed !== 'pageLeft')
          this.refuseReconciled(entry, rawFrame, entry.closed)
        return null
      }
      return (await this.handleFrame(entry, rawFrame)) ?? null
    } catch (err) {
      // A bug is reported here, as no WebSocket host awaits a message's handling. The wire goes on, unless its page
      // waits for the RECONCILED that won't come: then it ends as a lost one, and the page resumes on the next.
      if (!(err instanceof ProtocolViolationError)) {
        handleTelefunctionBug(err)
        if (readTag(rawFrame) === TAG.RECONCILE) this.endFault(entry.wire, { scope: 'loss' })
      } else {
        const fault: Fault = { scope: 'channel', ix: channelOf(rawFrame), cause: 'frameRefused', wire: 'loss' }
        this.endFault(err.target ?? entry.wire, fault)
      }
      return null
    } finally {
      entry.state.recvBacklog.bytes -= byteLength
      entry.state.recvBacklog.frames--
    }
  }

  terminateWire(wire: Wire): void {
    this.endFault(wire, { scope: 'session', cause: 'unreadable' })
  }

  /** Ends the affected channel or session and closes the wire when the fault requires it. */
  endFault(wire: Wire, fault: Fault): void {
    const entry = this.wires.get(wire)
    if (!entry) return
    if (entry.drainingPageLeft && fault.scope === 'loss') return this.endPageLeftDrain(entry)
    const session = entry.holds
    // A wire that holds no session speaks for no channel, so whatever it did it goes as a loss, and its page reopens: a
    // wire before its first RECONCILE, a staged probe, one whose session another wire took.
    if (session === null || fault.scope === 'loss') {
      entry.sender.close('dropped')
      return this.closeWire(entry, {
        how: 'transient',
        refusal: null,
        fromUpload: fault.scope === 'loss' ? fault.fromUpload : undefined,
      })
    }
    // The instant a session's end, where this is one, is kept until: counted from the decision, before its teardown.
    const keptUntil = performance.now() + keptEndWindowOf(this.options.pingInterval, this.options.reconnectTimeout)
    // A wire the end closes says it as its last word: what its channels send on it from here goes no more, kept in
    // their replay for their next attach.
    if (fault.scope !== 'channel') entry.sender.close('first')
    else if (fault.wire === 'kept') {
      if (this.endChannelAt(entry, fault.ix, fault.cause)) return
    } else {
      entry.sender.close('first')
      if (this.endChannelAt(entry, fault.ix, fault.cause)) {
        // The page left for good: its other channels end now, with no reopen to wait for.
        if (entry.drainingPageLeft) return this.endPageLeftDrain(entry)
        return this.closeWire(entry, { how: 'transient', refusal: frameRefusal(fault.cause, fault.ix) })
      }
    }
    // A frame that names no channel ends the session. The page reads the end at its reopen if it misses the wire's last
    // word.
    const cause = fault.scope === 'session' ? fault.cause : 'unreadable'
    this.sessions.keepEnd(session.id, cause, session.high, keptUntil)
    this.endSessionOn(entry, cause)
  }

  /** Refuses unregistered channels before closing the wire and ending the session's registered channels. */
  private endSessionOn(entry: WireEntry, cause: SessionCause): void {
    entry.sender.close('first')
    entry.state.awaited.refuseAll(cause)
    this.closeWire(entry, { how: cause, refusal: frameRefusal(cause, undefined) })
  }

  /** Refuses a channel now or when it registers. Returns false if the wire does not know this index. */
  private endChannelAt(entry: WireEntry, ix: number | undefined, cause: FrameRefusalCause): boolean {
    if (ix === undefined) return false
    const handle = entry.holds?.channels.get(ix)
    if (handle) {
      handle.channel._onServerEnd(cause)
      return true
    }
    const awaited = entry.state.awaited.get(ix)
    if (!awaited) return false
    entry.state.awaited.refuse(awaited, cause)
    return true
  }

  /** Returns a RECONCILE's or barrier's `ReconcileOutcome` for the caller to send. Before a RECONCILE, a channel frame
   *  is a violation; PING, PIECES_ACK, PREPARE and BARRIER go through their own checks. */
  private handleFrame(
    entry: WireEntry,
    rawFrame: Uint8Array<ArrayBuffer>,
  ): null | ReconcileOutcome | Promise<ReconcileOutcome | null> {
    const frame = decodeClientFrame(rawFrame, WIRE_MAX_CTRL_FRAME_BYTES)
    this.countTook(entry, rawFrame)
    if (frame.tag === TAG.PING) {
      this.handlePing(entry, frame.ended)
      return null
    }
    if (frame.tag === TAG.PIECES_ACK) {
      const known = entry.sender.pieces?.headroom.acknowledged(frame)
      assertProtocol(known, 'PIECES_ACK for nothing sent')
      entry.sender.rebalanceMemory()
      return null
    }
    assertProtocol(this.stages.get(entry.wire) === undefined, 'frame on a staged probe')
    if (frame.tag === TAG.PREPARE) return this.handlePrepare(entry, frame.payload, rawFrame.byteLength)
    if (frame.tag === TAG.BARRIER) return this.handleBarrier(entry, frame.payload)
    if (frame.tag === TAG.RECONCILE) return this.handleReconcile(entry, frame.payload)
    const session = entry.holds
    assertProtocol(session, 'frame on a wire that holds no session')
    const channelFrame = frame as ChannelFrame
    // A frame for a channel the wire awaits is held until the channel attaches, counted in the recv backlog meanwhile.
    const awaited = entry.state.awaited.get(channelFrame.index)
    if (awaited && awaited.status.tag !== 'expired') {
      entry.state.awaited.hold(awaited, channelFrame, rawFrame.byteLength)
      return null
    }
    this.dispatchChannelFrame(session, channelFrame)
    return null
  }

  /** Records bytes the page confirms receiving and checks the count against bytes sent. */
  private countTook(entry: WireEntry, rawFrame: Uint8Array<ArrayBuffer>): void {
    const took = tookOf(rawFrame)
    const pieces = entry.sender.pieces
    if (took === null || !pieces) return
    const known = pieces.headroom.heartbeat(took, performance.now())
    assertProtocol(known, 'the page says it took more bytes than this wire sent it')
    entry.sender.rebalanceMemory()
  }

  /** Answers PING after earlier receives so the PONG confirms all frames handled in order. */
  private handlePing(entry: WireEntry, ended: PingEntry[]): void {
    assertProtocol(ended.length <= MAX_CHANNELS_PER_CONNECTION, 'PING over entry cap')
    this.resetPingTimer(entry)
    // The session's channels acknowledge what arrived, so the page's replay lets it go.
    for (const { channel } of entry.holds?.channels.values() ?? []) channel._acknowledge()
    if (ended.length === 0 || entry.state.recvChain === null) return this.pong(entry, this.answerPing(entry, ended))
    // What it names, the page sent before it: answered once the frames ahead of it had their turn.
    this.pong(entry, [])
    void this.chainRecv(entry, async () => {
      if (entry.closed === null) this.pong(entry, this.answerPing(entry, ended))
    })
  }

  /** A RECONCILE opens or reopens the page's session on `entry`, or, for an attempt older than one answered or for a
   *  session the server ended, ends the wire or the session instead. */
  private handleReconcile(entry: WireEntry, ctrl: ReconcilePayload): null | ReconcileOutcome {
    // An open its wire can't send is refused before anything kept is answered or any channel it names is touched.
    this.admitReconcile(entry, ctrl)
    const kept = this.sessions.keptOf(ctrl.sessionId)
    if (kept !== undefined) {
      // An attempt not above the highest the record holds is older than one the server answered: it takes nothing.
      if (ctrl.attempt === undefined || ctrl.attempt <= kept.high) {
        this.endFault(entry.wire, { scope: 'loss' })
        return null
      }
      // A reopen of a session the server ended gets the same end, before anything of it is claimed, attached or
      // awaited, and so does each channel it names. The record is not written again: only its highest attempt
      // rises, so that one between this and the last, read later still, takes nothing; its instant stays.
      if (kept.end !== 'retired') {
        kept.high = ctrl.attempt
        this.refuseNamed(ctrl.open, entry, kept.end)
        this.endSessionOn(entry, kept.end)
        return null
      }
      // A newer attempt of a session that retired takes it again.
      this.sessions.revive(ctrl.sessionId)
    }
    if (this.isStale(entry, ctrl)) {
      this.endFault(entry.wire, { scope: 'loss' })
      return null
    }
    this.claimSessionForReconcile(ctrl, entry)
    return this.reconcile(entry, ctrl)
  }

  /** The channels a RECONCILE on `entry` names, where it is a RECONCILE, end with `cause`: its wire ended its session
   *  before its turn. */
  private refuseReconciled(entry: WireEntry, rawFrame: Uint8Array<ArrayBuffer>, cause: SessionCause): void {
    if (readTag(rawFrame) !== TAG.RECONCILE) return
    const frame = decodeClientFrame(rawFrame, WIRE_MAX_CTRL_FRAME_BYTES)
    assert(frame.tag === TAG.RECONCILE)
    this.refuseNamed(frame.payload.open, entry, cause)
  }

  /** A RECONCILE an end of its session covers, `cause`'s, refuses each channel it names, registered or not: one the
   *  server has ends now, and an initial one it hasn't registered yet ends as it registers, within `connectTtl`. */
  private refuseNamed(open: ReconcileOpenEntry[], entry: WireEntry, cause: SessionCause): void {
    for (const each of open) {
      const channel = this.channels.get(each.id)?.channel
      if (channel) channel._onServerEnd(cause)
      // Keep the first refusal until registration or its original deadline, even if later reopens name the channel.
      else if (each.initial && !this.registrationWaits.refuses(each.id)) {
        const refused: AwaitedChannel = {
          channelId: each.id,
          open: each,
          entry,
          status: { tag: 'waiting', timer: null, result: { tag: 'refused', cause } },
        }
        this.registrationWaits.wait(refused, this.options.connectTtl)
      }
    }
  }

  /** Refuses an invalid RECONCILE before it can claim a session or change any channels. */
  private admitReconcile(entry: WireEntry, ctrl: ReconcilePayload): void {
    const held = entry.holds
    // A page has one session, and names it on every wire: a wire that holds one speaks for that one alone.
    assertProtocol(held === null || ctrl.sessionId === held.id, "RECONCILE names another session than its wire's")
    // The page names what changed only on the wire that holds its session: elsewhere it can't know what the server holds.
    assertProtocol(ctrl.released === undefined || held !== null, 'RECONCILE released on another wire')
    assertProtocol(
      held !== null || ctrl.attempt !== undefined,
      'RECONCILE without its attempt on a wire that holds no session',
    )
  }

  /** Whether a RECONCILE on a wire that doesn't hold the session comes from an older attempt of the page's than the one
   *  that took the session: read after it, it takes nothing, claims no stage, and its wire goes as a loss. */
  private isStale(entry: WireEntry, ctrl: ReconcilePayload): boolean {
    if (entry.holds !== null || ctrl.attempt === undefined) return false
    const named = this.sessions.get(ctrl.sessionId)
    return named !== undefined && ctrl.attempt <= named.high
  }

  /** Answers each closed channel the page lists on its session's wire: the last seq the server has from it, or null
   *  once the channel is gone. */
  private answerPing(entry: WireEntry, ended: PingEntry[]): PongEntry[] {
    const session = entry.holds
    if (session === null) return []
    const answers: PongEntry[] = []
    for (const { ix, lastSeq } of ended) {
      const channel = session.channels.get(ix)?.channel
      if (channel === undefined) {
        answers.push({ ix, lastSeq: null })
        continue
      }
      channel._onPageClosed(lastSeq)
      const released = this.ended.release(channel)
      answers.push({ ix, lastSeq: released ? null : channel._lastClientSeq })
    }
    return answers
  }

  private pong(entry: WireEntry, ended: PongEntry[]): void {
    entry.state.pongedAt = performance.now()
    entry.sender.send(withTook(encode.pong(ended), entry.sender.pieces?.receiver.took ?? 0))
  }

  private dispatchChannelFrame(session: Session, frame: ChannelFrame): void {
    // Frame for an ix that's no longer in the session — client closed the channel and the
    // server reconciled it out, but a frame was still in flight. Drop silently.
    session.channels.get(frame.index)?.channel._dispatchFrame(frame)
  }

  /** An ordinary reconnect cancels a staged upgrade for the same session. */
  private claimSessionForReconcile(ctrl: ReconcilePayload, entry: WireEntry): void {
    if (ctrl.sessionId === entry.holds?.id) return
    this.stages.claim(ctrl.sessionId)
  }

  private handlePrepare(entry: WireEntry, payload: PreparePayload, rawByteLength: number): null {
    const { wire } = entry
    assertProtocol(entry.holds === null, 'PREPARE on a wire that holds a session')
    const session = this.sessions.get(payload.sessionId)
    assertProtocol(session, 'PREPARE for an unknown session')
    // An older attempt's than the session's wire or its stage: the probe goes as a loss, and nothing else is touched.
    if (payload.attempt <= session.high || !this.stages.stage(wire, payload, rawByteLength)) {
      this.endFault(wire, { scope: 'loss' })
      return null
    }
    // From the READY on, the page holds back what it would send on its old wire, its confirmations included.
    for (const { channel } of session.channels.values()) channel._onPageMoving()
    entry.sender.send(encode.ready({ upgradeId: payload.upgradeId }))
    return null
  }

  /** Verifies that the barrier belongs to the session and staged WebSocket before applying it. */
  private handleBarrier(entry: WireEntry, ctrl: BarrierPayload): Promise<ReconcileOutcome> | null {
    const probe = this.stages.probeFor(ctrl.sessionId)
    const stage = probe === undefined ? undefined : this.stages.get(probe)
    const session = entry.holds
    // A newer reopen took the session from the barrier's wire: the barrier is stale. Its own stage goes, and so does
    // its wire, which holds nothing; a stage under another `upgradeId` is another attempt's.
    if (session === null || session.id !== ctrl.sessionId) {
      if (probe !== undefined && stage?.upgradeId === ctrl.upgradeId) this.stages.abandon(probe)
      this.endFault(entry.wire, { scope: 'loss' })
      return null
    }
    // A barrier for no stage, a committing one or another upgrade's is refused SILENTLY (the page's attempt deadline is
    // its only watchdog): its wire still holds the session, and the stage waits for its own barrier.
    if (probe === undefined || stage?.phase !== 'staged' || stage.upgradeId !== ctrl.upgradeId) return null

    try {
      // Admission policy — `decodeClientFrame` has already established the frame's shape.
      for (const channel of ctrl.open) {
        assertProtocol(isChannelId(channel.id), 'channel id over byte cap')
      }
      // A page numbers its probe after the wire it moves off.
      assertProtocol(stage.attempt > session.high, "staged attempt not above the session's", probe)

      const wsEntry = this.wires.get(probe)
      assert(wsEntry, 'staged probe has no wire entry')

      this.stages.commit(probe)
      this.moveAwaited(entry, wsEntry, ctrl.open)
      return this.attachBarrier(wsEntry, { ...ctrl, attempt: stage.attempt }, stage.upgradeId)
    } catch (err) {
      this.stages.clear(probe)
      throw retargetToProbe(err, probe)
    }
  }

  /** Attaches the channels a barrier names to the WebSocket it commits. */
  private async attachBarrier(
    wsEntry: WireEntry,
    ctrl: ReconcilePayload,
    upgradeId: string,
  ): Promise<ReconcileOutcome> {
    const probe = wsEntry.wire
    try {
      // `reconcile` ran against the staged WS, so the outcome already carries it as `deliverTo`. Awaited: the stage
      // stays committing for a microtask, so a claim of the old session that runs in it is refused.
      const outcome = await this.reconcile(wsEntry, ctrl, true)
      return { ...outcome, upgradeId }
    } catch (err) {
      throw retargetToProbe(err, probe)
    } finally {
      this.stages.clear(probe)
    }
  }

  // ── Reconcile + attach ──────────────────────────────────────────────

  /** `isBarrier`: this commit retires the old wire's session, so the outcome names that wire, which gets a FIN once
   *  the new wire's RECONCILED has gone out. */
  private reconcile(entry: WireEntry, ctrl: ReconcilePayload, isBarrier = false): ReconcileOutcome {
    entry.sender.owesReconciled()
    try {
      return this.settleReconcile(entry, ctrl, isBarrier)
    } catch (err) {
      // A bug: no RECONCILED will go, and what the wire holds for it would stay held on a wire that is up. It ends as a
      // lost wire does, its channels keeping their grace; a protocol violation ends it for good where it is caught.
      if (!(err instanceof ProtocolViolationError)) this.endFault(entry.wire, { scope: 'loss' })
      throw err
    }
  }

  private settleReconcile(entry: WireEntry, ctrl: ReconcilePayload, isBarrier: boolean): ReconcileOutcome {
    const { state } = entry
    this.resetPingTimer(entry)
    const held = entry.holds
    // The session keeps its id for its life. One the server has no record of starts under the id the page named, which
    // the page made: its end is then kept under that id from its first wire on.
    const session = held ?? this.sessions.get(ctrl.sessionId) ?? this.sessions.create(ctrl.sessionId)
    // Missed frames are replayed where the RECONCILE comes on a wire that doesn't hold the session yet: the wire that
    // holds it, and a barrier's old wire read up to its FIN, still deliver them.
    const replay = !isBarrier && session.holder !== entry
    const { released } = ctrl
    // Transfer ownership before any channel callbacks can run on the new wire.
    const previous = session.holder === entry ? null : session.holder
    if (previous !== null) previous.holds = null
    session.holder = entry
    session.high = Math.max(session.high, ctrl.attempt ?? session.high)
    entry.holds = session
    previous?.state.awaited.stop()
    const retiredWire = isBarrier ? (previous?.wire ?? null) : null
    const attached =
      released === undefined
        ? this.attachSession(session, ctrl.open, entry, replay)
        : this.attachChanges(session, ctrl.open, released, entry)

    // Closed while this RECONCILE settled: a transient close keeps its channels' reconnect grace, the others end them.
    if (entry.closed !== null) {
      state.attaching.clear()
      this.releaseSession(entry)
      this.detachSession(session, entry.closed)
      state.awaited.stop()
      throw new ProtocolViolationError('wire closed mid-reconcile')
    }

    state.attaching.clear()
    return { sessionId: session.id, attached, retiredWire, deliverTo: entry.wire }
  }

  /** Attaches the channels a full-session RECONCILE names; the session's channels it leaves out end. */
  private attachSession(
    session: Session,
    open: ReconcilePayload['open'],
    entry: WireEntry,
    replay: boolean,
  ): ChannelHandle[] {
    const handles = open.map((each) => this.attach(each, entry, replay)).filter((h): h is ChannelHandle => h !== null)
    const previous = this.sessions.setChannels(session, handles)
    // Channels of the session that the page did NOT re-include are recovery-failed.
    const keptIxes = new Set(handles.map((h) => h.ix))
    for (const [ix, prevHandle] of previous) if (!keptIxes.has(ix)) this.detachHandle(prevHandle, 'recoveryFailed')
    entry.state.awaited.forgetUnnamed(open)
    return handles
  }

  /** Attaches the channels a RECONCILE of what changed names to the session, and ends each one the page released. */
  private attachChanges(
    session: Session,
    open: ReconcileOpenEntry[],
    released: number[],
    entry: WireEntry,
  ): ChannelHandle[] {
    const { awaited } = entry.state
    const heldId = (ix: number): string | undefined => session.channels.get(ix)?.channel.id ?? awaited.get(ix)?.open.id
    // A lower bound on the channels the wire holds once this frame applies, counted before any is allocated.
    let held = session.channels.size + awaited.unattached
    for (const ix of new Set(released)) if (heldId(ix) !== undefined) held--
    for (const { id, ix } of open) {
      const heldAs = heldId(ix)
      // An index names one channel until the page releases it, and a page holds one end of a channel.
      assertProtocol(heldAs === undefined || heldAs === id, 'RECONCILE names a held index under another id')
      const heldAt = this.sessions.indexOf(session.id, id)
      assertProtocol(heldAt === undefined || heldAt === ix, 'RECONCILE names a held channel under another index')
      if (heldAs === undefined) held++
    }
    assertProtocol(held <= MAX_CHANNELS_PER_CONNECTION, 'RECONCILE over the wire channel cap')
    const handles: ChannelHandle[] = []
    for (const each of open) {
      const handle = this.attach(each, entry, false)
      if (handle === null) continue
      handles.push(handle)
      this.sessions.add(session, handle)
    }
    for (const ix of released) {
      const handle = this.sessions.remove(session, ix)
      if (handle) this.detachHandle(handle, 'recoveryFailed')
    }
    entry.state.awaited.forget(released)
    return handles
  }

  /** Attaches registered channels and defers initial channels still waiting for registration. */
  private attach(open: ReconcileOpenEntry, entry: WireEntry, replay: boolean): ChannelHandle | null {
    if (open.probe !== undefined) entry.sender.answerProbe(open.ix, open.probe)
    const awaited = entry.state.awaited.get(open.ix)
    if (awaited) {
      awaited.open = open
      if (awaited.status.tag !== 'attached') return null
    }
    const existing = this.channels.get(open.id)?.channel
    if (existing) {
      entry.state.attaching.add(existing)
      return this.attachChannel(existing, open, entry, replay)
    }
    if (open.initial && !awaited) this.awaitChannel(open, entry)
    return null
  }

  private awaitChannel(open: ReconcileOpenEntry, entry: WireEntry): void {
    const awaited: AwaitedChannel = {
      channelId: open.id,
      open,
      entry,
      status: { tag: 'waiting', timer: null, result: { tag: 'pending', frames: [] } },
    }
    this.registrationWaits.wait(awaited, this.options.connectTtl)
    entry.state.awaited.add(awaited)
  }

  /** Attaches waiters in start order so the latest one owns the channel. */
  private attachAwaited(awaited: AwaitedChannel, channel: ServerChannel): void {
    const { entry, status } = awaited
    assert(status.tag === 'waiting')
    if (status.result.tag === 'refused') return channel._onServerEnd(status.result.cause)
    const session = entry.holds
    // A wire awaits only while it holds its session: the handover and the wire's close stop its waits.
    assert(session !== null, 'a wire that holds no session awaits a channel')
    // A session can address a channel at only one index.
    if (this.sessions.indexOf(session.id, channel.id) !== undefined) {
      return this.endFault(entry.wire, { scope: 'session', cause: 'unreadable' })
    }
    entry.state.attaching.add(channel)
    const handle = this.attachChannel(channel, awaited.open, entry, false)
    entry.state.attaching.delete(channel)
    if (!handle) {
      entry.state.awaited.expire(awaited)
      return
    }
    this.sessions.add(session, handle)
    entry.state.awaited.attach(awaited)
    // Runs once the registering code has added its listeners. The ATTACH_RESULT goes after the held frames, so its
    // lastSeq counts them.
    const settle = async (): Promise<void> => {
      if (entry.state.awaited.get(awaited.open.ix) !== awaited) return
      this.dispatchHeld(awaited)
      entry.sender.send(encode.attachResult(awaited.open.ix, channel._lastClientSeq))
      channel._confirmWant()
    }
    void this.chainRecv(entry, settle).catch(handleTelefunctionBug)
  }

  /** Dispatches queued frames and refuses only the affected channel if a frame violates the protocol. */
  private dispatchHeld(awaited: AwaitedChannel): void {
    const { entry } = awaited
    const held = entry.state.awaited.take(awaited)
    const session = entry.holds
    assert(session !== null, 'a wire that holds no session awaits a channel')
    try {
      for (const { frame } of held) this.dispatchChannelFrame(session, frame)
    } catch (err) {
      if (!(err instanceof ProtocolViolationError)) throw err
      this.endFault(entry.wire, { scope: 'channel', ix: awaited.open.ix, cause: 'frameRefused', wire: 'kept' })
    }
  }

  /** Moves the barrier's awaited channels to the WebSocket; an attached one first gets what the old wire held. */
  private moveAwaited(oldEntry: WireEntry, wsEntry: WireEntry, open: ReconcileOpenEntry[]): void {
    for (const { ix } of open) {
      const awaited = oldEntry.state.awaited.get(ix)
      if (!awaited) continue
      if (awaited.status.tag === 'attached') this.dispatchHeld(awaited)
      else {
        // The WebSocket awaits it from now on, with what it held.
        const held = oldEntry.state.awaited.take(awaited)
        awaited.entry = wsEntry
        wsEntry.state.awaited.add(awaited, held)
      }
    }
  }

  /** Attaches a channel and optionally replays frames the page missed. Returns null if the replay was released. */
  private attachChannel(
    channel: ServerChannel,
    open: ReconcileOpenEntry,
    { sender }: WireEntry,
    replay: boolean,
  ): ChannelHandle | null {
    const buffer = channel._replayBuffer
    if (buffer === null) return null
    channel._onPageAttach(open.lastSeq, replay)
    const peer = new IndexedPeer({ sender, index: open.ix, replay: buffer })
    if (replay) for (const frame of buffer.getAfter(open.lastSeq)) sender.send(frame)
    channel._attachPeer(peer, open)
    if (this.ended.has(channel)) this.ended.keep(channel, null)
    return { channel, ix: open.ix, peer }
  }

  private releaseSession(entry: WireEntry): void {
    const session = entry.holds
    if (session === null) return
    entry.holds = null
    session.holder = null
    this.sessions.dropIfEmpty(session)
  }

  /** Keeps channels for reconnection after a transient loss and removes the registry entries after a terminal close. */
  private detachSession(session: Session, reason: DetachReason): void {
    if (reason !== 'transient' && session.holder !== null) this.releaseSession(session.holder)
    const channels =
      reason === 'transient' ? [...session.channels.values()] : this.sessions.removeSession(session).values()
    for (const handle of channels) this.detachHandle(handle, reason)
  }

  private detachHandle(h: ChannelHandle, reason: DetachReason): void {
    const { peer } = h
    // The session keeps its channels for the page's reconnect, and nothing of the wire that went.
    h.peer = null
    // Keep ended channels attachable during the reconnect window after a transient loss.
    if (this.ended.has(h.channel)) {
      if (peer) h.channel._onPeerDisconnect(peer, this.options.reconnectTimeout)
      if (reason === 'transient') this.ended.keep(h.channel, this.options.reconnectTimeout)
      else this.ended.release(h.channel)
      return
    }
    switch (reason) {
      case 'pageLeft':
        h.channel._onPeerGone(new ChannelPageLeftError())
        return
      case 'transient':
        if (peer) h.channel._onPeerDisconnect(peer, this.options.reconnectTimeout)
        return
      case 'recoveryFailed':
        h.channel._onPeerRecoveryFailure()
        return
      default:
        h.channel._onPeerGone(END_CAUSE[reason].error())
    }
  }

  // ── Per-wire plumbing (recv chain, ping) ────────────────

  private chainRecv<T>(entry: WireEntry, fn: () => Promise<T>): Promise<T> {
    const prev = entry.state.recvChain ?? Promise.resolve()
    const next = prev.then(fn, fn).finally(() => {
      if (entry.state.recvChain === next) entry.state.recvChain = null
    })
    entry.state.recvChain = next
    return next
  }

  private pingDeadlineOf(entry: WireEntry): number {
    return pingDeadline(this.options.pingInterval, entry.transport.type)
  }

  /** A wire that closed keeps no timer. */
  private resetPingTimer(entry: WireEntry): void {
    if (entry.closed !== null || entry.drainingPageLeft) return
    entry.state.lastReceivedAt = performance.now()
    this.armPingDeadline(entry, entry.state.lastReceivedAt + this.pingDeadlineOf(entry))
  }

  /** Checks for a dead wire after giving already-queued socket reads a chance to run. */
  private armPingDeadline(entry: WireEntry, dueAt: number, recheck = false): void {
    const { wire, state } = entry
    state.pingTimer.arm(dueAt, () => {
      // A PING waits behind what the page queued, so the wire is dead only a deadline after its last bytes and after
      // the data it announced.
      const deadline = this.pingDeadlineOf(entry)
      const deadAt = Math.max(state.lastReceivedAt + deadline, entry.sender.pieces?.receiver.expectedBy(deadline) ?? 0)
      const now = performance.now()
      if (now < deadAt) return this.armPingDeadline(entry, deadAt)
      // Timers run before the sockets are read: after server code that held the event loop past the deadline, the
      // page's PING may be waiting unread, on a POST the server reads only some turns later. The page gets back the
      // time the timer ran late, when the server read nothing.
      if (!recheck) return this.armPingDeadline(entry, now + (now - dueAt), true)
      // Transient close so each channel gets its `reconnectTimeout` grace via
      // `_onPeerDisconnect`. Wire-level state is rebuilt by the next reconcile.
      this.endFault(wire, { scope: 'loss' })
    })
  }
}

function resolveMuxServerOptions(): MuxServerOptions {
  const c = getChannelConfig()
  return {
    reconnectTimeout: c.reconnectTimeout,
    idleTimeout: c.idleTimeout,
    pingInterval: c.pingInterval,
    creditWindow: creditWindowOf(c.maxMemory, c.maxChannelMemory),
    connectTtl: c.connectTtl,
    sseFlushThrottle: c.sseFlushThrottle,
    ssePostIdleFlushDelay: c.ssePostIdleFlushDelay,
    transports: c.transports,
    transportsWithoutWs: c.transports.filter((t) => t !== CHANNEL_TRANSPORT.WS),
  }
}

// Lazy because `getGlobalObject` evaluates its factory eagerly — the factory needs
// `ChannelMux` fully initialized, so defer until first access.
function getGlobals(): { mux: ChannelMux } {
  return getGlobalObject('wire-protocol/channel/server/ChannelMux.ts', () => ({ mux: new ChannelMux() }))
}
