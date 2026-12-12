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
  MAX_CHANNELS_PER_CONNECTION,
  WIRE_MAX_RAW_FRAME_BYTES,
  CHANNEL_TRANSPORT,
  type ChannelTransport,
  type ChannelTransports,
} from '../../constants.js'
import {
  channelOf,
  decodeClientFrame,
  encode,
  isOneFrame,
  messageFrames,
  type Demand,
  type GrantRow,
} from '../../wire/frame.js'
import { readTag } from '../../wire/header.js'
import { TAG, isWireCtrlTag } from '../../wire/tags.js'
import { keptEndWindowOf, pingDeadline } from '../../wire/pingDeadline.js'
import { getSessionToken } from '../../wire/requestKind.js'
import { ProtocolViolationError, assertProtocol } from '../../wire/protocolViolation.js'
import { frameRefusal, type Refusal } from '../../refusal.js'
import { ChannelPageLeftError } from '../channelErrors.js'
import { END_CAUSE, type FrameRefusalCause, type SessionCause } from '../endCause.js'
import type { ChannelFrame, PingEntry, PongEntry } from '../../wire/frame.js'
import { PREPARE_MAX_FRAME_BYTES, WIRE_MAX_CTRL_FRAME_BYTES } from '../../wire/payloads.js'
import type {
  CallWant,
  PreparePayload,
  ReconcileOpenEntry,
  ReconcilePayload,
  UploadChainOffer,
} from '../../wire/payloads.js'
import { IndexedPeer } from './IndexedPeer.js'
import type { BufferedWireQueue } from '../../flowControl/WireMux.js'
import { countsFrontier } from '../../flowControl/PathEstimate.js'
import { Fragments } from '../../wire/fragments.js'
import { creditWindowOf } from '../../flowControl/credit.js'
import { WireSender, type WireSenderOwner } from './WireSender.js'
import { EndedChannels } from './EndedChannels.js'
import { UpgradeStages, type UpgradeStagesOwner } from './UpgradeStages.js'
import { SessionRegistry, type ChannelHandle, type Session } from './SessionRegistry.js'
import { AwaitedChannels, RegistrationWaits, type AwaitedChannel } from './AwaitedChannels.js'
import { RecvBacklog } from './RecvBacklog.js'
import type { ServerChannel } from './ServerChannel.js'
import { UploadChain } from './UploadChain.js'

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
  /** Closes the transport after the mux removes the wire. `held` is its last session, if any. */
  close(wire: TWire, end: ServerEnd, held: SessionHold | null): void
  /** Set if the wire's uplink can move to streaming POSTs: the home they go to. */
  uploadHome?: (wire: TWire) => string | undefined
} & (
  | {
      /** True if the peer gets a message only once all of it has arrived, as on a WebSocket (see `fragments.ts`). */
      wholeMessages: true
    }
  | {
      wholeMessages: false
      /** What the wire holds back for its page. */
      queueOf(wire: TWire): BufferedWireQueue
    }
)

/** A transient loss or a terminal refusal carried by the transport's close signal. `uploadLost`: a transient loss of the
 *  wire's upload, whose socket the transport closes on its own terms. */
type ServerEnd = { how: Exclude<WireClose, 'pageLeft'> | 'uploadLost'; refusal: Refusal | null }

/** The scope and cause of a failure the server must handle on a wire. */
type Fault =
  /** A refused channel frame. An unknown index escalates the fault to the session. */
  | { scope: 'channel'; ix: number | undefined; cause: FrameRefusalCause; wire: 'kept' | 'loss' }
  /** A terminal fault for all channels in the session. */
  | { scope: 'session'; cause: SessionCause }
  /** The wire is lost: its channels wait `reconnectTimeout` for their page. */
  | { scope: 'loss' }

/** The result used to send RECONCILED after a RECONCILE. */
type ReconcileOutcome = {
  sessionId: string
  /** Each `lastSeq` is read as the RECONCILED goes out, so it counts what was dispatched before then. */
  attached: ChannelHandle[]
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
type SessionHold = { sessionId: string; attempt: number }

type DetachReason = WireClose | 'recoveryFailed'

/** How a frame arrived: `read` off the wire, counting toward what the receipts say was read; in a batch POST, which
 *  doesn't; or put back together from its pieces. */
type Arrival = 'read' | 'uncounted' | 'pieced'

type WireState = {
  pingTimer: DeadlineTimer
  /** When the wire last delivered a frame, or the ping deadline was last set. */
  lastReceivedAt: number
  /** The frames the page sends in PIECEs, put back together. */
  fragments: Fragments
  /** When the last PONG went out. */
  pongedAt: number
  recvChain: Promise<unknown> | null
  /** The PING, RECEIPT and RECEIPT_REQ turns under way, which skip the recv chain: tracked where uploads await them. */
  immediateTurns: Set<Promise<unknown>>
  /** A message can complete at most one RECONCILE. */
  messageReconcile: Promise<ReconcileOutcome | null> | null
  /** Whether a PING of this message acknowledged the session's channels: the message's other PINGs don't again. */
  messagePinged: boolean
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
  /** The streaming POSTs that carry a WebSocket wire's uplink, where its transport offers them. */
  uploads: UploadChain | null
  /** The wire this one took its session from at an upgrade, its stream draining to its FIN. The page sends nothing on
   *  it, so no ping deadline tells whether it reads it: it ends with this wire, through which the page goes on. */
  drains: WireEntry | null
  /** The wire whose `drains` this one is, till either closes. */
  drainedBy: WireEntry | null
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
class ChannelMux implements WireSenderOwner, UpgradeStagesOwner {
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
  /** Reverse index for transports with a stable connId (SSE). Lets data POSTs locate the
   *  live stream wire, and catches a duplicate-connId reconnect racing teardown. */
  private readonly wiresByConnId = new Map<string, Wire>()
  /** The upload chains of its WebSocket wires, by ID: the uploads find their chain here. */
  private readonly uploadChains = new Map<string, UploadChain>()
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

  /** The largest frame a page may send, whole or in pieces: the runtime's limit on one message, where it has one. */
  get maxFrameBytes(): number {
    return getAdapterMaxFrameBytes() ?? WIRE_MAX_RAW_FRAME_BYTES
  }

  /** Bounds how long SSE can read a request body after its wire closes. */
  get pingInterval(): number {
    return this.options.pingInterval
  }

  get reconnectTimeout(): number {
    return this.options.reconnectTimeout
  }

  /** Upload IDs are only usable in the mux that issued them. */
  uploadChain(id: string): UploadChain | undefined {
    return this.uploadChains.get(id)
  }

  /** In ms, the least gap of the receipts a page's batch POSTs carry: nine tenths of a POST's throttle, less the idle
   *  flush the least way back already waited. */
  get batchedFeedbackFloor(): number {
    const { sseFlushThrottle, ssePostIdleFlushDelay } = this.options
    return 0.9 * Math.max(0, sseFlushThrottle - ssePostIdleFlushDelay)
  }

  // ── Channel registry ──────────────────────────────────────────

  /** Makes a channel available for the client to attach. */
  registerChannel(channel: ServerChannel<any, any>, request?: Request): void {
    const registered = this.channels.get(channel.id)
    assertProtocol(registered === undefined || registered.channel === channel, `channel ${channel.id} is taken`)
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
    const registered = this.channels.get(id)
    assert(registered)
    this.ended.release(registered.channel)
  }

  // ── Wire lifecycle (transport-facing) ───────────────────────────────

  onWireOpen<TWire>(wire: TWire, transport: ServerTransport<TWire>): void {
    const recvBacklog = new RecvBacklog()
    const attaching = new Set<ServerChannel>()
    const entry: WireEntry = {
      wire,
      state: {
        pingTimer: new DeadlineTimer({ unref: true }),
        lastReceivedAt: 0,
        fragments: new Fragments(),
        pongedAt: performance.now(),
        recvChain: null,
        immediateTurns: new Set(),
        messageReconcile: null,
        messagePinged: false,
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
        heldChannels: () => entry.holds?.channels,
        attaching,
        onPastBacklog: () => this.endFault(wire, { scope: 'loss' }),
        onSendError: (err) => {
          handleTelefunctionBug(err)
          this.endFault(wire, { scope: 'loss' })
        },
      }),
      holds: null,
      closed: null,
      uploads: null,
      drains: null,
      drainedBy: null,
    }
    if (
      transport.uploadHome !== undefined &&
      transport.type === CHANNEL_TRANSPORT.WS &&
      this.options.transports.includes(CHANNEL_TRANSPORT.SSE)
    ) {
      const uploads = new UploadChain({
        owner: {
          onUploadMessage: (message) => void this.dispatchAndReconcile(entry, message).catch(handleTelefunctionBug),
          pendingTurns: () => this.pendingTurns(entry),
          canReply: () => entry.sender.isOpen,
          onWireBytes: () => this.onWireBytes(wire),
          onUploadLost: () => {
            entry.sender.close('dropped')
            this.closeWire(entry, { how: 'uploadLost', refusal: null })
          },
          endFault: (fault) => this.endFault(wire, fault),
          acknowledgeUpload: (index) => entry.sender.send(encode.streamRequestOpenAck(index)),
        },
        preFinTimeoutMs: 3 * this.pingInterval,
        maxFrameBytes: this.maxFrameBytes,
        home: transport.uploadHome(wire),
      })
      entry.uploads = uploads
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
    if (entry.uploads?.onSocketMessage(rawFrame)) return
    await this.dispatchAndReconcile(entry, rawFrame)
  }

  private async dispatchAndReconcile(entry: WireEntry, rawFrame: Uint8Array<ArrayBuffer>): Promise<void> {
    const outcome = await this.dispatchMessage(entry, rawFrame, true)
    if (outcome) this.sendReconciled(entry.wire, outcome)
  }

  sendReconciled(wire: Wire, outcome: ReconcileOutcome): void {
    const entry = this.wires.get(wire)
    if (entry) {
      entry.sender.sendReconciled(
        encode.reconciled({
          sessionId: outcome.sessionId,
          open: outcome.attached.map((h) => ({ ix: h.ix, lastSeq: h.channel._lastClientSeq })),
          reconnectTimeout: this.options.reconnectTimeout,
          idleTimeout: this.options.idleTimeout,
          pingInterval: this.options.pingInterval,
          maxFrameBytes: this.maxFrameBytes,
          creditWindow: this.options.creditWindow,
          sseFlushThrottle: this.options.sseFlushThrottle,
          ssePostIdleFlushDelay: this.options.ssePostIdleFlushDelay,
          transports: isWebSocketEnabled() ? this.options.transports : this.options.transportsWithoutWs,
          ...uploadOffer(entry),
        }),
      )
    }
    for (const { channel } of outcome.attached) channel._confirmWant()
  }

  /** The wire's socket sent what it held: what the ledger holds for the wire and the socket no longer holds goes. */
  onWireDrain(wire: Wire): void {
    this.wires.get(wire)?.sender.rebalanceMemory()
  }

  /** The wire's transport saw it close: the mux forgets it. Returns the session the wire held, if it held one. */
  onWireClosed(wire: Wire, reason: WireClose): SessionHold | undefined {
    const entry = this.wires.get(wire)
    if (!entry || entry.uploads?.isDraining) return undefined
    const held = this.decideClose(entry, reason)
    this.dispose(entry, reason)
    return held ?? undefined
  }

  /** The WebSocket's page left for good: what its uploads still carry is read first, up to the upload its close names. */
  onWirePageLeft(wire: Wire, closeReason: string | undefined): void {
    const entry = this.wires.get(wire)
    if (entry?.uploads && !entry.uploads.isDraining) {
      const drain = entry.uploads.startPageLeftDrain(closeReason, performance.now() + this.pingDeadlineOf(entry))
      if (drain !== null) {
        entry.state.pingTimer.disarm()
        entry.sender.close('dropped')
        void this.finishPageLeftDrain(entry, drain).catch(handleTelefunctionBug)
        return
      }
    }
    this.onWireClosed(wire, 'pageLeft')
  }

  private async finishPageLeftDrain(entry: WireEntry, drain: Promise<void>): Promise<void> {
    try {
      await drain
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
    const how = end.how === 'uploadLost' ? 'transient' : end.how
    const held = this.decideClose(entry, how)
    try {
      entry.sender.handLastEnds()
      entry.transport.close(entry.wire, end, held)
    } finally {
      this.dispose(entry, how)
    }
  }

  /** The wire is closed, as `reason` says: it leaves the mux's indexes. Returns the session it held, read before the
   *  wire releases it. */
  private decideClose(entry: WireEntry, reason: WireClose): SessionHold | null {
    const { wire } = entry
    entry.closed = reason
    this.wires.delete(wire)
    if (entry.uploads !== null) this.uploadChains.delete(entry.uploads.id)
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
    this.stages.drop(wire)
    if (entry.drainedBy !== null) {
      entry.drainedBy.drains = null
      entry.drainedBy = null
    }
    const { drains } = entry
    if (drains !== null) {
      entry.drains = null
      drains.drainedBy = null
      this.endFault(drains.wire, { scope: 'loss' })
    }
    // A wire that holds no session speaks for no channel: its page's channels are another wire's, or none.
    const session = entry.holds
    if (session === null) return
    this.releaseSession(entry)
    // Channels survive a transient close (`_onPeerDisconnect`'s reconnectTimeout grace); the others end them.
    this.detachSession(session, reason)
    // The session's wire is gone, so no BARRIER commits its stage.
    this.stages.abandon(session.id)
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

  /** As `onWireMessage`, but a RECONCILE's outcome is returned for the caller to send: SSE sends the
   *  RECONCILED once the stream it answers is open. `counted`: whether its frames count toward what the RECEIPTs say
   *  was read; a batch POST's don't, as the page may send one again. */
  dispatchWireMessage(wire: Wire, rawFrame: Uint8Array<ArrayBuffer>, counted = true): Promise<ReconcileOutcome | null> {
    const entry = this.wires.get(wire)
    return entry === undefined ? Promise.resolve(null) : this.dispatchMessage(entry, rawFrame, counted)
  }

  private dispatchMessage(
    entry: WireEntry,
    rawFrame: Uint8Array<ArrayBuffer>,
    counted: boolean,
  ): Promise<ReconcileOutcome | null> {
    entry.state.messageReconcile = null
    entry.state.messagePinged = false
    // One read: every frame of the message arrived with it.
    entry.sender.ingress.arrived(performance.now())
    const arrival = counted ? 'read' : 'uncounted'
    try {
      if (isOneFrame(rawFrame)) return this.dispatchFrame(entry, rawFrame, arrival)
      assertProtocol(entry.sender.wholeMessages, 'frames in one message on a wire whose messages are its frames')
      for (const frame of messageFrames(rawFrame)) {
        if (entry.closed !== null) break
        void this.dispatchFrame(entry, frame, arrival)
      }
    } catch (err) {
      if (!(err instanceof ProtocolViolationError)) throw err
      this.terminateWire(entry.wire)
    }
    // Whichever frame completed it, a piece of it too.
    return entry.state.messageReconcile ?? Promise.resolve(null)
  }

  /** PING, RECEIPT and RECEIPT_REQ skip the recv chain, which would tie liveness and the path to its slowest handler.
   *  A frame `read` off the wire counts toward what its RECEIPTs say was read; one put back together counted as its
   *  PIECEs. */
  private dispatchFrame(
    entry: WireEntry,
    rawFrame: Uint8Array<ArrayBuffer>,
    arrival: Arrival,
  ): Promise<ReconcileOutcome | null> {
    const { state } = entry
    const byteLength = rawFrame.byteLength
    const fault = this.overBudget(entry, rawFrame)
    if (fault !== null) {
      this.endFault(entry.wire, fault)
      return Promise.resolve(null)
    }
    if (!this.chargeEarly(entry, rawFrame, arrival)) {
      this.endFault(entry.wire, { scope: 'loss' })
      return Promise.resolve(null)
    }
    const tag = readTag(rawFrame)
    if (arrival === 'read' && countsFrontier(rawFrame)) entry.sender.ingress.counted(entry.sender.units(byteLength))
    if (tag === TAG.PIECE) return this.receivePiece(entry, rawFrame)
    const now = performance.now()
    state.recvBacklog.add(channelOf(rawFrame), byteLength, 1)
    state.lastReceivedAt = now
    const exec = (): Promise<ReconcileOutcome | null> => this.runInboundTurn(entry, rawFrame, byteLength, arrival)
    if (tag === TAG.PING || tag === TAG.RECEIPT || tag === TAG.RECEIPT_REQ) return this.immediateTurn(entry, exec)
    this.answerArrival(entry, now)
    if (tag !== TAG.RECONCILE) return this.chainRecv(entry, exec)
    // Each one owes a RECONCILED, and a page has one out at a time.
    assertProtocol(state.messageReconcile === null, 'a second RECONCILE in one message')
    if (entry.sender.wholeMessages) {
      const receipt = encode.reconcileTaken()
      // A RECONCILE waiting behind other frames starts its reply deadline on its own receipt.
      if (state.recvChain !== null) entry.sender.send(receipt)
      else entry.sender.carry(receipt)
    }
    state.messageReconcile = this.chainRecv(entry, exec)
    return state.messageReconcile
  }

  /** The frame a piece completes is dispatched as one that came whole. */
  private receivePiece(entry: WireEntry, rawFrame: Uint8Array<ArrayBuffer>): Promise<ReconcileOutcome | null> {
    const { state } = entry
    const now = performance.now()
    state.lastReceivedAt = now
    this.answerArrival(entry, now)
    const piece = decodeClientFrame(rawFrame)
    assert(piece.tag === TAG.PIECE)
    // Pieces let a frame exceed the runtime's limit on one message, so its total is checked against that limit here.
    assertProtocol(piece.total <= this.maxFrameBytes, 'PIECE of a frame over the cap')
    const { fragments } = state
    const heldBefore = fragments.held
    const assembled = fragments.add(piece, piece.piece)
    // The part of a frame it holds counts in the recv backlog, as the whole frame will.
    state.recvBacklog.add(undefined, fragments.held - heldBefore, 0)
    if (assembled === null) return Promise.resolve(null)
    // A page routes no frame: the server's own PUBLISH_TOs go one way.
    assertProtocol(assembled.head === null, 'routed PIECE from a page')
    return this.dispatchFrame(entry, assembled.frame, 'pieced')
  }

  /** Charges a staged probe's frame to the early bytes its READY granted, as the page counts them (`countsFrontier`):
   *  false once past them. */
  private chargeEarly(entry: WireEntry, rawFrame: Uint8Array<ArrayBuffer>, arrival: Arrival): boolean {
    // Only a wire that holds no session can be a staged probe; a frame put back together was charged as its PIECEs.
    if (entry.holds !== null || arrival === 'pieced') return true
    const stage = this.stages.of(entry.wire)
    if (stage === undefined || !countsFrontier(rawFrame)) return true
    stage.earlyLeft -= rawFrame.byteLength
    return stage.earlyLeft >= 0
  }

  /** Bytes reached `wire`: while a frame takes longer than the ping deadline to arrive, they show the wire is alive. */
  onWireBytes(wire: Wire): void {
    const entry = this.wires.get(wire)
    if (!entry) return
    entry.state.lastReceivedAt = performance.now()
    this.answerArrival(entry, entry.state.lastReceivedAt)
  }

  /** A wire whose bytes keep arriving, the latest at `now`, gets a PONG each ping interval, as its PING may wait behind
   *  an upload. */
  private answerArrival(entry: WireEntry, now: number): void {
    if (now - entry.state.pongedAt >= this.options.pingInterval) this.pong(entry, [])
  }

  /** Checks the frame's size and the receive backlog before anything reads the frame. Each tag has its own cap, so a
   *  frame padded past its tag's is refused unread. Past the backlog, the one channel past a channel's window ends, else
   *  the session. */
  private overBudget(entry: WireEntry, rawFrame: Uint8Array<ArrayBuffer>): Fault | null {
    const tag = readTag(rawFrame)
    const cap =
      tag === TAG.PREPARE
        ? PREPARE_MAX_FRAME_BYTES
        : isWireCtrlTag(tag) && tag !== TAG.PIECE
          ? WIRE_MAX_CTRL_FRAME_BYTES
          : this.maxFrameBytes
    const byteLength = rawFrame.byteLength
    if (byteLength > cap) {
      return { scope: 'channel', ix: channelOf(rawFrame), cause: 'frameOverLimit', wire: 'loss' }
    }
    const { state } = entry
    if (state.recvBacklog.withinBase(byteLength)) return null
    const ix = state.recvBacklog.overflowing(rawFrame, entry.holds?.channels, state.awaited)
    if (ix === null) return null
    if (ix === 'session') return { scope: 'session', cause: 'receiveBudget' }
    return { scope: 'channel', ix, cause: 'overflow', wire: 'loss' }
  }

  private async runInboundTurn(
    entry: WireEntry,
    rawFrame: Uint8Array<ArrayBuffer>,
    byteLength: number,
    arrival: Arrival,
  ): Promise<ReconcileOutcome | null> {
    try {
      // A turn queued on a wire that closed since takes nothing: the close dealt with what the wire held, and what the
      // frame names the page names again on its next wire. Once the wire ended its session, the page names its channels
      // on no other wire, and those a RECONCILE queued behind that end names end with its cause.
      if (entry.closed !== null) {
        if (entry.closed !== 'transient' && entry.closed !== 'pageLeft')
          this.refuseReconciled(entry, rawFrame, entry.closed)
        return null
      }
      return await this.handleFrame(entry, rawFrame, arrival)
    } catch (err) {
      // A bug is reported here, as no WebSocket host awaits a message's handling. The wire goes on, unless its page
      // waits for the RECONCILED that won't come: then it ends as a lost one, and the page resumes on the next.
      if (!(err instanceof ProtocolViolationError)) {
        handleTelefunctionBug(err)
        if (readTag(rawFrame) === TAG.RECONCILE) this.endFault(entry.wire, { scope: 'loss' })
      } else {
        const fault: Fault = { scope: 'channel', ix: channelOf(rawFrame), cause: 'frameRefused', wire: 'loss' }
        this.endFault(entry.wire, fault)
      }
      return null
    } finally {
      entry.state.recvBacklog.add(channelOf(rawFrame), -byteLength, -1)
    }
  }

  terminateWire(wire: Wire): void {
    this.endFault(wire, { scope: 'session', cause: 'unreadable' })
  }

  /** Ends the affected channel or session and closes the wire when the fault requires it. */
  endFault(wire: Wire, fault: Fault): void {
    const entry = this.wires.get(wire)
    if (!entry) return
    if (entry.uploads?.isDraining && fault.scope === 'loss') return this.endPageLeftDrain(entry)
    const session = entry.holds
    // A wire that holds no session speaks for no channel, so whatever it did it goes as a loss, and its page reopens: a
    // wire before its first RECONCILE, a staged probe, one whose session another wire took.
    if (session === null || fault.scope === 'loss') {
      entry.sender.close('dropped')
      return this.closeWire(entry, { how: 'transient', refusal: null })
    }
    // The instant a session's end, where this is one, is kept until: counted from the decision, before its teardown.
    const keptUntil = performance.now() + keptEndWindowOf(this.options.pingInterval, this.options.reconnectTimeout)
    const scoped = fault.scope === 'channel'
    if (scoped && fault.wire === 'kept' && this.endChannelAt(entry, session, fault.ix, fault.cause)) return
    // A wire the end closes says it as its last word: what its channels send on it from here goes no more, kept in
    // their replay for their next attach.
    entry.sender.close('first')
    if (scoped && fault.wire === 'loss' && this.endChannelAt(entry, session, fault.ix, fault.cause)) {
      // The page left for good: its other channels end now, with no reopen to wait for.
      if (entry.uploads?.isDraining) return this.endPageLeftDrain(entry)
      return this.closeWire(entry, { how: 'transient', refusal: frameRefusal(fault.cause, fault.ix) })
    }
    // A frame that names no channel ends the session. The page reads the end at its reopen if it misses the wire's last
    // word.
    const cause = fault.scope === 'session' ? fault.cause : 'unreadable'
    this.sessions.keepEnd(session.id, cause, session.high, keptUntil)
    this.endSessionOn(entry, cause)
  }

  /** Refuses unregistered channels before closing the wire, whose sender closed with its ends first, and ending the
   *  session's registered channels. */
  private endSessionOn(entry: WireEntry, cause: SessionCause): void {
    entry.state.awaited.refuseAll(cause)
    this.closeWire(entry, { how: cause, refusal: frameRefusal(cause, undefined) })
  }

  /** Refuses a channel now or when it registers. Returns false if the wire does not know this index. */
  private endChannelAt(entry: WireEntry, session: Session, ix: number | undefined, cause: FrameRefusalCause): boolean {
    if (ix === undefined) return false
    const handle = session.channels.get(ix)
    if (handle) {
      handle.channel._onServerEnd(cause)
      return true
    }
    const awaited = entry.state.awaited.get(ix)
    if (!awaited) return false
    entry.state.awaited.refuse(awaited, cause)
    return true
  }

  /** Returns a RECONCILE's `ReconcileOutcome` for the caller to send, null for any other frame. Before a RECONCILE, a
   *  channel frame is a violation; PING, RECEIPT, RECEIPT_REQ, PREPARE and BARRIER go through their own checks. */
  private handleFrame(
    entry: WireEntry,
    rawFrame: Uint8Array<ArrayBuffer>,
    arrival: Arrival,
  ): null | ReconcileOutcome | Promise<ReconcileOutcome | null> {
    const frame = decodeClientFrame(rawFrame)
    if (frame.tag === TAG.PING) {
      this.handlePing(entry, frame.ended)
      return null
    }
    if (frame.tag === TAG.RECEIPT) {
      // A draining page's sender closed with its socket; its channels still take their grants.
      if (!entry.uploads?.isDraining)
        entry.sender.receipt(frame, performance.now(), arrival === 'uncounted' ? this.batchedFeedbackFloor : 0)
      this.applyGrants(entry, frame.rows)
      return null
    }
    if (frame.tag === TAG.RECEIPT_REQ) {
      entry.sender.ingress.marked(frame.mark, frame.demand !== null)
      if (frame.demand) this.applyDemand(entry, frame.demand)
      return null
    }
    if (frame.tag === TAG.PREPARE) return this.handlePrepare(entry, frame.payload)
    if (frame.tag === TAG.BARRIER) return this.handleBarrier(entry, frame.attempt)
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

  /** The page's grants of the session's channels: a channel the wire doesn't carry, attached elsewhere or gone, has its
   *  grants again on the wire it attaches on. */
  private applyGrants(entry: WireEntry, rows: GrantRow[]): void {
    const channels = this.grantsSession(entry)?.channels
    for (const row of rows) channels?.get(row.ix)?.channel._onGrant(row)
  }

  /** The page's credit for some of the session's channels ran out: they may grow their windows. */
  private applyDemand(entry: WireEntry, { roundUs, rows }: Demand): void {
    const channels = this.grantsSession(entry)?.channels
    const round = roundUs === 0 ? Number.POSITIVE_INFINITY : roundUs / 1000
    for (const { ix, axes } of rows) channels?.get(ix)?.channel._onDemand(axes, round)
  }

  /** The session a wire's grants and demands are for: the one it holds, or the one a probe is staged to take. A grant is
   *  a limit, not a step, so one that arrives on the probe before the commit applies at once, as the old wire's do. */
  private grantsSession(entry: WireEntry): Session | undefined {
    if (entry.holds !== null) return entry.holds
    const stage = this.stages.of(entry.wire)
    return stage && this.sessions.get(stage.sessionId)
  }

  /** Answers PING after earlier receives so the PONG confirms all frames handled in order. */
  private handlePing(entry: WireEntry, ended: PingEntry[]): void {
    assertProtocol(ended.length <= MAX_CHANNELS_PER_CONNECTION, 'PING over entry cap')
    this.resetPingTimer(entry)
    // The session's channels acknowledge what arrived, so the page's replay lets it go.
    if (!entry.state.messagePinged) {
      entry.state.messagePinged = true
      for (const { channel } of entry.holds?.channels.values() ?? []) channel._acknowledge()
    }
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
        entry.sender.close('first')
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
    const frame = decodeClientFrame(rawFrame)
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
    if (entry.holds !== null) return false
    // `admitReconcile` let in no RECONCILE without its attempt on a wire that holds no session.
    assert(ctrl.attempt !== undefined)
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
    entry.sender.send(encode.pong(ended))
  }

  private dispatchChannelFrame(session: Session, frame: ChannelFrame): void {
    // Frame for an ix that's no longer in the session — client closed the channel and the
    // server reconciled it out, but a frame was still in flight. Drop silently.
    session.channels.get(frame.index)?.channel._dispatchFrame(frame)
  }

  /** An ordinary reconnect cancels a staged upgrade for the same session. */
  private claimSessionForReconcile(ctrl: ReconcilePayload, entry: WireEntry): void {
    if (ctrl.sessionId === entry.holds?.id) return
    this.stages.abandon(ctrl.sessionId)
  }

  /** Stages the probe for the session the PREPARE names, and sends READY with the bytes the page may send on it before
   *  the commit. What the probe sends from here waits behind the stage, in order, and runs once the commit or the
   *  stage's end released it. */
  private handlePrepare(entry: WireEntry, payload: PreparePayload): null {
    const { wire } = entry
    assertProtocol(entry.holds === null, 'PREPARE on a wire that holds a session')
    const session = this.sessions.get(payload.sessionId)
    assertProtocol(session, 'PREPARE for an unknown session')
    // An older attempt's than the session's wire or its stage: the probe goes as a loss, and nothing else is touched.
    const stage = payload.attempt <= session.high ? null : this.stages.stage(wire, payload)
    if (stage === null) {
      this.endFault(wire, { scope: 'loss' })
      return null
    }
    void this.chainRecv(entry, () => stage.ended)
    entry.sender.send(encode.ready({ earlyBytes: stage.earlyBytes, ...uploadOffer(entry) }))
    return null
  }

  /** The session's wire ends its uplink with the BARRIER, behind everything the page sent on it: the session moves to
   *  the probe staged for the BARRIER's attempt. A BARRIER whose stage is gone does nothing: its probe closed, which
   *  told the page, and the wire keeps the session. */
  private handleBarrier(entry: WireEntry, attempt: number): null {
    // A page moves off SSE alone, whose stream ends with the FIN behind what it holds.
    assertProtocol(!entry.sender.wholeMessages, 'BARRIER on a WebSocket')
    const session = entry.holds
    // A newer reopen took the session from the barrier's wire, and ended the stage: the wire holds nothing.
    if (session === null) {
      this.endFault(entry.wire, { scope: 'loss' })
      return null
    }
    const stage = this.stages.take(session.id, attempt)
    if (stage === null) return null
    const probe = this.wires.get(stage.probe)
    // A stage ends with its probe's close, and a session's attempt rises only by a commit or a RECONCILE, which ends it.
    assert(probe !== undefined)
    assert(stage.attempt > session.high)
    this.commitUpgrade(entry, probe, session, stage.attempt)
    return null
  }

  /** Moves `session` from `retired`, its wire, to `probe`, in one turn: what the page sent on `retired` was read, the
   *  BARRIER last; what it sent on `probe` runs once the stage released it, behind this turn. What the server sent on
   *  `retired` goes ahead of its FIN, and the page holds what comes on `probe` until then. */
  private commitUpgrade(retired: WireEntry, probe: WireEntry, session: Session, attempt: number): void {
    // The channels `retired` awaits, attached or not, are the probe's to await, with what they hold.
    retired.state.awaited.handOver(probe.state.awaited, probe)
    retired.state.pingTimer.disarm()
    probe.drains = retired
    retired.drainedBy = probe
    retired.holds = null
    session.holder = probe
    session.high = attempt
    probe.holds = session
    this.resetPingTimer(probe)
    probe.sender.send(encode.committed())
    for (const handle of session.channels.values()) {
      const replay = handle.channel._replayBuffer
      if (replay === null) continue
      handle.peer = new IndexedPeer({ sender: probe.sender, index: handle.ix, replay })
      handle.channel._movePeer(handle.peer)
    }
    retired.sender.seal(encode.fin())
  }

  // ── Reconcile + attach ──────────────────────────────────────────────

  private reconcile(entry: WireEntry, ctrl: ReconcilePayload): ReconcileOutcome {
    entry.sender.owesReconciled()
    try {
      return this.settleReconcile(entry, ctrl)
    } catch (err) {
      // A bug: no RECONCILED will go, and what the wire holds for it would stay held on a wire that is up. It ends as a
      // lost wire does, its channels keeping their grace; a protocol violation ends it for good where it is caught.
      if (!(err instanceof ProtocolViolationError)) this.endFault(entry.wire, { scope: 'loss' })
      throw err
    }
  }

  private settleReconcile(entry: WireEntry, ctrl: ReconcilePayload): ReconcileOutcome {
    const { state } = entry
    this.resetPingTimer(entry)
    const held = entry.holds
    // The session keeps its id for its life. One the server has no record of starts under the id the page named, which
    // the page made: its end is then kept under that id from its first wire on.
    const session = held ?? this.sessions.get(ctrl.sessionId) ?? this.sessions.create(ctrl.sessionId)
    // Missed frames are replayed where the RECONCILE comes on a wire that doesn't hold the session yet: the wire that
    // holds it still delivers them.
    const replay = session.holder !== entry
    const { released } = ctrl
    // Transfer ownership before any channel callbacks can run on the new wire.
    const previous = session.holder === entry ? null : session.holder
    if (previous !== null) previous.holds = null
    session.holder = entry
    session.high = Math.max(session.high, ctrl.attempt ?? session.high)
    entry.holds = session
    previous?.state.awaited.stop()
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
    return { sessionId: session.id, attached }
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
    // lastSeq counts them, on the wire that awaits the channel by then: an upgrade's commit may have moved it.
    const settle = async (): Promise<void> => {
      const { entry } = awaited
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

  /** Attaches a channel and optionally replays frames the page missed. Returns null if the replay was released. */
  private attachChannel(
    channel: ServerChannel,
    open: ReconcileOpenEntry,
    { sender }: WireEntry,
    replay: boolean,
  ): ChannelHandle | null {
    const buffer = channel._replayBuffer
    if (buffer === null) return null
    const endMissing = channel._onPageAttach(buffer, open.lastSeq)
    const peer = new IndexedPeer({ sender, index: open.ix, replay: buffer })
    if (replay) for (const frame of buffer.getAfter(open.lastSeq)) sender.send(frame)
    channel._attachPeer(peer, open, endMissing)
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

  /** Where uploads carry the wire's messages, an upload's answer waits for its immediate turns too. */
  private immediateTurn<T>(entry: WireEntry, fn: () => Promise<T>): Promise<T> {
    if (entry.uploads === null) return fn()
    const { immediateTurns } = entry.state
    const turn = fn().finally(() => immediateTurns.delete(turn))
    immediateTurns.add(turn)
    return turn
  }

  /** The wire's inbound turns under way: its recv chain's tail and its immediate turns, or null where none is. */
  private pendingTurns({ state: { recvChain, immediateTurns } }: WireEntry): Promise<unknown> | null {
    if (immediateTurns.size === 0) return recvChain
    return Promise.allSettled([recvChain, ...immediateTurns])
  }

  private pingDeadlineOf(entry: WireEntry): number {
    return pingDeadline(this.options.pingInterval, entry.transport.type)
  }

  /** A wire that closed keeps no timer, nor one draining to its FIN: a PING the page sent before its BARRIER may arrive
   *  after it. */
  private resetPingTimer(entry: WireEntry): void {
    if (entry.closed !== null || entry.drainedBy !== null || entry.uploads?.isDraining) return
    entry.state.lastReceivedAt = performance.now()
    this.armPingDeadline(entry, entry.state.lastReceivedAt + this.pingDeadlineOf(entry))
  }

  /** Checks for a dead wire after giving already-queued socket reads a chance to run. */
  private armPingDeadline(entry: WireEntry, dueAt: number, recheck = false): void {
    const { wire, state } = entry
    state.pingTimer.arm(dueAt, () => {
      // A PING waits behind what the page queued, so the wire is dead only a deadline after its last bytes: a frame
      // larger than what crosses in that time on the slowest link comes in PIECEs.
      const deadline = this.pingDeadlineOf(entry)
      const deadAt = state.lastReceivedAt + deadline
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

/** The uploads a WebSocket wire offers its page, in its RECONCILEDs and, on a probe, its READY. */
function uploadOffer({ uploads }: WireEntry): { uploadChain?: UploadChainOffer } {
  return uploads === null ? {} : { uploadChain: { id: uploads.id, home: uploads.home } }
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
