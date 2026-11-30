export { SseTransport }

import { assert } from '../../../utils/assert.js'
import {
  CHANNEL_PING_INTERVAL_MS,
  CHANNEL_TRANSPORT,
  SSE_FLUSH_THROTTLE_MS,
  SSE_POST_FLOOR_MS,
  SSE_POST_IDLE_FLUSH_DELAY_MS,
  SSE_POST_MAX_BYTES,
  SSE_POST_MIN_BYTES,
  SSE_POST_MIN_BYTES_PER_S,
  SSE_POST_TARGET_MS,
  SSE_RECONCILE_DEADLINE_MS,
  UPGRADE_DRAIN_TIMEOUT_MS,
  WIRE_PIECES_ACK_GAP_MS,
} from '../../constants.js'
import { heartbeatHold } from '../../wire/pingDeadline.js'
import {
  U32_SIZE,
  encodeU32,
  encodeLengthPrefixedBlob,
  encodeSseRequest,
  encodeSseRequestMetadata,
} from '../../wire/envelope.js'
import { createPushReadableStream, type PushReadableStream } from '../../../utils/pushReadableStream.js'
import { Uplink } from '../../flowControl/client/Uplink.js'
import { Downlink } from '../../flowControl/client/Downlink.js'
import { LossyCarrier, type LossyPath } from '../../flowControl/LossyCarrier.js'
import { REQUEST_KIND, REQUEST_KIND_HEADER, getMarkedRequestUrl } from '../../wire/requestKind.js'
import { getWireUrl } from './getSessionUrl.js'
import { decode, encode, isOneFrame, messageFrames, ms32 } from '../../wire/frame.js'
import { TAG, isSequencedTag } from '../../wire/tags.js'
import { readTag, readU16 } from '../../wire/header.js'
import { pairPublishes } from './pairPublishes.js'
import type { ReconciledPayload } from '../../wire/payloads.js'
import { DeadlineScheduler } from './DeadlineScheduler.js'
import { SseEvents } from '../../wire/SseEvents.js'
import { Fifo } from '../../../utils/Fifo.js'
import { randomUuid } from '../../../utils/randomUuid.js'
import { settledOrAborted } from '../../../utils/settledOrAborted.js'
import type { OutboundFrame, OutboundFrameKind } from './ClientConnection.js'
import type { SseTransportOwner, TransportEnd } from './WireLifecycle.js'
import type { BarrierEmission, UpgradeSource } from './Upgrade.js'
import type { Heartbeat } from './Heartbeat.js'
import { asksLater, endOfWire, readAnswer, telefuncEndOf, type HttpAnswer } from './readAnswer.js'

type OutboxEntry = { frame: Uint8Array<ArrayBuffer>; deadline: number; queuedAt: number }

/** What the wire's event stream delivered, as its RECEIPTs tell the server: its bytes, when the last of them arrived,
 *  and when the newest RECEIPT_REQ did. */
type Took = { bytes: number; at: number; askAt: number }

/** A POST body built ahead from the outbox's first `count` entries, `first` through `last`. */
type OutboxFold = { blob: Blob; count: number; first: OutboxEntry; last: OutboxEntry }

type SseInitialBatchStage = {
  initialFrames: OutboundFrame[]
  movedOutbox: OutboxEntry[]
  movedBufferedFrames: OutboundFrame[]
}

/** A wire's streaming upload POST: its body, what aborts it alone, and its end: its answer, null where none came. */
type StreamUpload = {
  body: PushReadableStream<Uint8Array<ArrayBuffer>>
  abort: AbortController
  ended: Promise<HttpAnswer | null>
}

type SseEventStreamReader = ReturnType<typeof createSseEventStreamReader>

type OpenState =
  | { tag: 'idle' }
  | { tag: 'deferred'; timer: ReturnType<typeof setTimeout> }
  | { tag: 'opening' | 'awaiting-headers' | 'starting-reader' | 'open'; controller: AbortController }

const IDLE: OpenState = { tag: 'idle' }

/** A batch POST: the outbox entries it carried, its body's size, when it started, and whether it carried a RECONCILE. */
type BatchPost = { queued: OutboxEntry[]; bytes: number; startedAt: number; reconcile: boolean }
/** A batch POST as `takeOutboxHead` builds it from the head of the outbox: how many entries it takes, its body's size
 *  as it goes on the wire, and the data it carries, a stalled channel's alone or the other channels' together. */
type PostCut = { count: number; body: number; carries: number | 'others' | null }

/** What `SseTransport.foldOutbox` adds to the next POST's body at a time. */
const SSE_FOLD_BYTES = 1024 * 1024

type SseTransportOptions = {
  telefuncUrl: string
  fetchImpl: typeof fetch
  userHeaders: Record<string, string> | undefined
  owner: SseTransportOwner
}

/** The SSE transport: an event stream down, batch POSTs or one streaming POST up. */
class SseTransport implements UpgradeSource, LossyPath {
  private readonly telefuncUrl: string
  private readonly fetchImpl: typeof fetch
  private readonly userHeaders: Record<string, string> | undefined
  private readonly owner: SseTransportOwner
  readonly type = CHANNEL_TRANSPORT.SSE
  readonly carriesReconcileInOpen = true
  /** Paces the lossy sends of the wire it opened last. */
  private lossy = new LossyCarrier(this)
  /** The frames its wire's requests carried, each with its length, as the server counts them for its receipts. */
  private transmitted = 0
  /** The POST being built, which lossy values granted now go in, as far as it took the outbox's first `walked`. */
  private building: { cut: PostCut; walked: number } | null = null
  /** A lossy value missed the last POST built for the most a POST may carry: its link takes less than is sent. */
  private postFull = false
  /** How long its last answered batch POST took. */
  private lastPostMs = Infinity
  /** Each wire's own, so a POST still in flight for a wire that died isn't dispatched on the next one. */
  private connId = randomUuid()
  uplink = new Uplink()
  downlink = new Downlink(this.uplink)
  /** Whether the wire's frames go in batch POSTs for good: a channel's window is then the batch-POST one. A wire whose
   *  upload awaits the server's acknowledgement sends in batch POSTs meanwhile, but isn't batched yet. */
  get batched(): boolean {
    return this.streamRequest.tag === 'idle' || this.streamRequest.tag === 'failed'
  }
  heartbeat: Heartbeat | null = null
  private openState: OpenState = IDLE
  private abandonedStream: AbortController | null = null
  /** When a read of the wire's event stream last ended inside an event: a frame was crossing. */
  private partwayAt = Number.NEGATIVE_INFINITY
  private readonly abandonedControllers = new WeakSet<AbortController>()
  private outbox: OutboxEntry[] = []
  private took: Took = { bytes: 0, at: 0, askAt: 0 }
  /** The RECEIPT the outbox holds for the server, written as it goes, with what the event stream took by then. */
  private receipt: OutboxEntry | null = null
  /** The WINDOW the outbox holds for each channel, by its index. */
  private readonly creditWindows = new Map<number, OutboxEntry>()
  /** Data whose POST failed or was refused, waiting out `heldWait` (`hold`). */
  private held: OutboxEntry[] = []
  /** The one wait of the held data, for the whole wire: its timer releases it at `until`. */
  private heldWait: { timer: ReturnType<typeof setTimeout>; until: number } | null = null
  private readonly flushScheduler = new DeadlineScheduler(() => {
    void this.flushOutbox()
  })
  /** Bytes pushed to the outbox since `foldOutbox` last folded: when to fold, not what. */
  private unfolded = 0
  /** The next POST's body, as far as `foldOutbox` built it. */
  private folded: OutboxFold | null = null
  private lastPostStartedAt = Number.NEGATIVE_INFINITY
  /** What a batch POST is sized to carry: what its bytes take `SSE_POST_TARGET_MS` to cross at the rate the last ones did. */
  private postBytes = SSE_POST_MIN_BYTES
  /** The body of the batch POST out, 0 till it is encoded; null with none out. */
  private postOutBytes: number | null = null
  /** A batch POST is out. */
  private get flushing(): boolean {
    return this.postOutBytes !== null
  }
  /** The frames in `outbox`. */
  private outboxBytes = 0
  private flushThrottleMs = SSE_FLUSH_THROTTLE_MS
  private postIdleFlushDelayMs = SSE_POST_IDLE_FLUSH_DELAY_MS
  private heartbeatFlushDelayMs = heartbeatHold(CHANNEL_PING_INTERVAL_MS, CHANNEL_TRANSPORT.SSE)
  private drainCallbacks: Array<() => void> = []
  /** A barrier waiting for the POST out: it goes next, with the outbox. */
  private barrierTurn: (() => void) | null = null
  /** Use batch POSTs until the upload is acknowledged and any outstanding batch finishes. */
  private streamRequest:
    | { tag: 'idle' }
    | { tag: 'probing'; upload: StreamUpload }
    | { tag: 'acknowledged'; upload: StreamUpload }
    | { tag: 'active'; upload: StreamUpload }
    | { tag: 'failed' } = { tag: 'idle' }

  constructor({ telefuncUrl, fetchImpl, userHeaders, owner }: SseTransportOptions) {
    this.telefuncUrl = telefuncUrl
    this.fetchImpl = fetchImpl
    this.userHeaders = userHeaders
    this.owner = owner
    if (typeof window !== 'undefined') window.addEventListener('pagehide', this.onPageHide)
  }

  /** A page that leaves for good closes its wire, as a WebSocket's does; one kept in the back/forward cache keeps it.
   *  Nothing reads the answer of its POST: the page is gone, and the server's ping deadline ends a wire it never got. */
  private readonly onPageHide = (event: PageTransitionEvent): void => {
    if (event.persisted) return
    this.postClose()
    // The unload ends its requests next, which loses no wire: a WebSocket its upgrade opened says it closes for good.
    this.abandonActiveTransport()
  }

  /** Tells the server the wire closes for good. */
  private postClose(): void {
    // `keepalive`, as the request outlives the page; not `sendBeacon`, which can't send the request-kind header.
    void this.post(encodeSseRequest({ connId: this.connId, close: true }), undefined, { keepalive: true }).catch(
      () => {},
    )
  }

  async emitBarrier(buildFrame: () => OutboundFrame, signal: AbortSignal): Promise<BarrierEmission> {
    if (this.streamRequest.tag === 'active') {
      assert(this.flushing === false && this.outbox.length === 0)
      this.sendFrame(buildFrame())
      this.closeStreamRequest()
      return 'emitted'
    }
    // The page leaves this wire: an upload not yet carrying anything goes with it.
    this.closeStreamRequest()
    return this.emitBarrierBatch(buildFrame, signal)
  }

  /** The barrier goes last in a POST of its own with the outbox, whatever its answer (see `sendStandalonePost`). Past a
   *  size the page learned, the outbox's data goes ahead in POSTs of its own, under the same byte rule and with the
   *  answers every POST has (`flushOutbox`). It ends: sends are held from the barrier's emission (`gatesSends`). */
  private async emitBarrierBatch(buildFrame: () => OutboundFrame, signal: AbortSignal): Promise<BarrierEmission> {
    // The outbox goes with the barrier, so it waits only for the POST out, whose frames the server must take first.
    if (!(await this.takeTurn())) return 'not-emitted'
    while (this.owner.ssePostLimit < Infinity && this.outbox.some(isSequenced) && this.hasWire() && !signal.aborted) {
      void this.flushOutbox()
      if (!this.flushing) break
      if (!(await this.takeTurn())) return 'not-emitted'
    }
    if (!this.hasWire() || signal.aborted) {
      // The turn the POST's end handed it held the outbox back: it goes on as that end would have sent it.
      this.flushNextOrDrain()
      return 'not-emitted'
    }
    this.flushScheduler.cancel()
    const queued = this.takeOutbox().map(this.serialize)
    this.dropHeld()
    queued.push(buildFrame().frame)
    // The barrier may reach the server even if the POST fails, so it must never be replayed.
    await settledOrAborted(this.sendStandalonePost(queued), signal)
    return 'emitted'
  }

  /** Give the barrier the next POST if the current POST finishes within the drain deadline. */
  private async takeTurn(): Promise<boolean> {
    if (this.flushing) {
      let timer: ReturnType<typeof setTimeout> | undefined
      await new Promise<void>((resolve) => {
        this.barrierTurn = resolve
        timer = setTimeout(resolve, UPGRADE_DRAIN_TIMEOUT_MS)
      })
      clearTimeout(timer)
      this.barrierTurn = null
    }
    return !this.flushing
  }

  start(): void {
    if (this.openState.tag !== 'idle') return
    // Give startup code a reconcile window to register channels for the initial batch.
    const timer = setTimeout(() => void this.openStream(), SSE_RECONCILE_DEADLINE_MS)
    this.openState = { tag: 'deferred', timer }
  }

  private get transportAbort(): AbortController | null {
    const state = this.openState
    return state.tag === 'idle' || state.tag === 'deferred' ? null : state.controller
  }

  private resetOpenState(): void {
    if (this.openState.tag === 'deferred') clearTimeout(this.openState.timer)
    this.openState = IDLE
  }

  cancelAttempt(): void {
    const abortController = this.transportAbort
    this.resetOpenState()
    if (!abortController) return
    // Its open, upload and reader end with it, and say nothing: the open's frames go back to the outbox.
    this.abandonedControllers.add(abortController)
    this.closeStreamRequest()
    abortController.abort()
    this.settleDrained()
  }

  /** When the wire last delivered part of a frame and not its end: a frame was still crossing. */
  get frameCrossingAt(): number {
    return this.partwayAt
  }

  hasWire(): boolean {
    return this.transportAbort !== null
  }

  /** What paces its lossy sends while its wire is open. */
  get carrier(): LossyCarrier | null {
    return this.openState.tag === 'open' ? this.lossy : null
  }

  /** `LossyPath` */
  get transmittedBytes(): number {
    return this.transmitted
  }

  /** `LossyPath`: what the outbox holds, as its POST carries it; the upload takes a frame as it is sent. */
  get reservedBytes(): number {
    return this.streamRequest.tag === 'active' ? 0 : this.outboxBytes + U32_SIZE * this.outbox.length
  }

  /** `LossyPath`: the server confirms no byte of the wire but by its receipts. */
  get confirmedBytes(): number {
    return 0
  }

  /** `LossyPath`: the server answers an ask as it arrives, and asks go in POSTs, one out at a time, so the next leaves
   *  once the throttle ends and the POST before it came back. On the upload, they go as they are sent. */
  ackGapMs(baseRtt: number): number {
    return this.streamRequest.tag === 'active' ? WIRE_PIECES_ACK_GAP_MS : Math.max(this.flushThrottleMs, baseRtt)
  }

  /** `LossyPath`: an ask goes as data does, behind what waits. */
  ask(): void {
    this.sendFrame({ kind: 'data', frame: encode.receiptReq() })
  }

  /** `LossyPath`: its frames go in order. */
  readonly asksAhead = false

  /** `LossyPath`: in batches, its last POST came back within the throttle and had room for every value. */
  idlesBetweenBatches(): boolean {
    return this.streamRequest.tag !== 'active' && !this.postFull && this.lastPostMs < this.flushThrottleMs
  }

  /** `LossyPath`: a value goes in the POST being built where `takeOutboxHead` takes it behind all the outbox holds. */
  fitsNext(bytes: number): boolean {
    if (this.streamRequest.tag === 'active') return true
    const { building } = this
    if (building === null) return false
    for (; building.walked < this.outbox.length; building.walked++) {
      if (!this.joins(building.cut, this.outbox[building.walked]!.frame)) return false
    }
    const size = U32_SIZE + bytes
    if (this.fits(building.cut, size)) return (building.cut.carries ?? 'others') === 'others'
    if (building.cut.body + size > Math.min(this.owner.ssePostLimit, SSE_POST_MAX_BYTES)) this.postFull = true
    return false
  }

  /** `LossyPath`: the values wait for the next POST, which goes by the data deadline. */
  roomWanted(): void {
    if (!this.flushing && this.hasWire()) this.flushScheduler.schedule(this.getFrameDeadline('data', performance.now()))
  }

  /** `frame` leaves in a request of its wire: it counts, with its length, and an ask is handed. */
  private handed(frame: Uint8Array<ArrayBuffer>): void {
    this.transmitted += U32_SIZE + frame.byteLength
    if (frame[0] === TAG.RECEIPT_REQ) this.lossy.askHanded(performance.now())
  }

  /** The POST being built takes the lossy values that may go now. */
  private takeLossy(): void {
    this.building = { cut: this.newPostCut(), walked: 0 }
    this.postFull = false
    try {
      this.lossy.fill()
    } finally {
      this.building = null
    }
  }

  isConnecting(): boolean {
    return this.openState.tag !== 'idle' && this.openState.tag !== 'open'
  }

  sendFrame(frame: OutboundFrame): void {
    if (this.streamRequest.tag === 'active') {
      this.streamRequest.upload.body.push(encodeU32(frame.frame.byteLength))
      this.streamRequest.upload.body.push(frame.frame)
      return this.handed(frame.frame)
    }
    const now = performance.now()
    const own = this.getFrameDeadline(frame.kind, now)
    const deadline = frame.released ? Math.min(own, now + SSE_RECONCILE_DEADLINE_MS) : own
    const entry = { frame: frame.frame, deadline, queuedAt: now }
    if (isSequenced(entry) && this.holds(readU16(entry.frame, 1))) {
      this.held.push(entry)
      return
    }
    this.enqueue(entry, frame.kind, now)
  }

  /** Queues `entry` in the outbox, to go by its deadline. */
  private enqueue(entry: OutboxEntry, kind: OutboundFrameKind, now: number): void {
    const bytes = entry.frame.byteLength
    if (!this.coalesceWindow(entry)) {
      this.outbox.push(entry)
      this.outboxBytes += bytes
      this.unfolded = (this.outbox.length === 1 ? 0 : this.unfolded) + bytes
    }
    if (this.flushing) {
      this.foldOutbox()
      if (kind === 'heartbeat') this.unholdPing(entry)
    }
    // A timer pending is for the earliest deadline queued before this frame: only this frame's can come earlier.
    if (this.flushScheduler.pending && this.hasWire()) this.flushScheduler.schedule(entry.deadline)
    else this.scheduleFlush()
    // A whole POST is held: it goes without waiting out the throttle, which would cap an upload at a POST per throttle.
    if (entry.deadline <= now || this.headroom() <= 0) void this.flushOutbox()
  }

  /** The server asked what the event stream took: one RECEIPT is owed, and goes as acknowledgements do. */
  private oweReceipt(now: number): void {
    this.took.askAt = now
    if (this.streamRequest.tag === 'active')
      return this.sendFrame({ kind: 'acknowledgement', frame: this.receiptFrame() })
    if (this.receipt !== null) return
    const deadline = this.getFrameDeadline('acknowledgement', now)
    // Its own before the outbox can take it: a flush may take it at once.
    this.receipt = { frame: this.receiptFrame(), deadline, queuedAt: now }
    this.enqueue(this.receipt, 'acknowledgement', now)
  }

  private receiptFrame(): Uint8Array<ArrayBuffer> {
    const { bytes, at, askAt } = this.took
    const sentAt = performance.now()
    return encode.receipt({ took: bytes >>> 0, tookAtMs: ms32(at), askAtMs: ms32(askAt), sentAtMs: ms32(sentAt) })
  }

  /** `entry`'s bytes as it goes: an owed RECEIPT is written now. */
  private readonly serialize = (entry: OutboxEntry): Uint8Array<ArrayBuffer> => {
    if (entry !== this.receipt) return entry.frame
    this.receipt = null
    entry.frame = this.receiptFrame()
    return entry.frame
  }

  /** Merges a WINDOW into the one its channel's outbox holds, whose limit and last seq it carries further. */
  private coalesceWindow(entry: OutboxEntry): boolean {
    if (entry.frame[0] !== TAG.WINDOW) return false
    const ix = readU16(entry.frame, 1)
    const previous = this.creditWindows.get(ix)
    if (previous === undefined) {
      this.creditWindows.set(ix, entry)
      return false
    }
    previous.frame = entry.frame
    previous.deadline = Math.min(previous.deadline, entry.deadline)
    return true
  }

  /** While a POST is out, folds the outbox into the next body a MiB at a time: the flush after copies only the rest. */
  private foldOutbox(): void {
    if (this.unfolded < SSE_FOLD_BYTES) return
    this.unfolded = 0
    const folded = this.foldHeading(this.outbox)
    // A queued WINDOW or RECEIPT can change until the POST takes it.
    const windowAt =
      this.creditWindows.size === 0 && this.receipt === null
        ? -1
        : this.outbox.findIndex((entry) => entry.frame[0] === TAG.WINDOW || entry === this.receipt)
    const count = windowAt === -1 ? this.outbox.length : windowAt
    if (count <= (folded?.count ?? 0)) return
    const first = this.outbox[0]
    const last = this.outbox[count - 1]
    assert(first && last)
    const rest = this.outbox.slice(folded?.count ?? 0, count).map((entry) => entry.frame)
    this.folded = { blob: encodeLengthPrefixedBlob(rest, folded?.blob), count, first, last }
  }

  /** The fold, if it still heads `entries`. */
  private foldHeading(entries: OutboxEntry[]): OutboxFold | null {
    const folded = this.folded
    return folded !== null && entries[0] === folded.first && entries[folded.count - 1] === folded.last ? folded : null
  }

  private async openStream(): Promise<void> {
    const startedAt = performance.now()
    this.connId = randomUuid()
    this.took = { bytes: 0, at: 0, askAt: 0 }
    this.transmitted = 0
    this.lastPostMs = Infinity
    this.lossy.close()
    this.lossy = new LossyCarrier(this)
    this.uplink = new Uplink()
    this.downlink = new Downlink(this.uplink)
    const abortController = new AbortController()
    this.openState = { tag: 'opening', controller: abortController }
    const stage = this.stageInitialBatch()

    // The event stream and the upload's probe go together; frames go in batch POSTs until the server acknowledges it.
    const openBody = encodeSseRequest(
      { connId: this.connId, streamResponse: true },
      stage.initialFrames.map((entry) => entry.frame),
    )
    for (const { frame } of stage.initialFrames) this.handed(frame)
    const ssePromise = this.post(openBody, abortController.signal, { accept: 'text/event-stream' })
    const upload = this.streamRequest.tag === 'failed' ? null : this.openUpload(abortController)
    this.owner.onTransportReconcileSent(this, openBody.size)

    const body = await this.openDownstream(ssePromise, stage, abortController)
    if (!body || this.transportAbort !== abortController) return
    this.owner.onTransportAnswered(this)
    if (this.outbox.length > 0) void this.flushOutbox()

    const reader = createSseEventStreamReader(
      body.getReader() as ReadableStreamDefaultReader<Uint8Array<ArrayBuffer>>,
      abortController,
      (bytes, partway) => {
        // Once the page left this wire, its stream says nothing of the wire in use.
        const heartbeat = this.transportAbort === abortController ? this.heartbeat : null
        if (heartbeat === null) return
        const now = performance.now()
        heartbeat.noteReceived(bytes, now)
        if (partway) this.partwayAt = now
      },
    )
    void this.readEvents(reader, abortController, () => {
      if (upload) this.acknowledgeUpload(upload, abortController)
    })
    if (this.transportAbort !== abortController) return
    this.openState = { tag: 'open', controller: abortController }
    this.owner.onTransportOpen(this, startedAt)
    if (this.outbox.length > 0) void this.flushOutbox()
  }

  /** The downstream's body, or `null` when it didn't open or its wire was dropped meanwhile. */
  private async openDownstream(
    ssePromise: Promise<Response>,
    stage: SseInitialBatchStage,
    abortController: AbortController,
  ): Promise<ReadableStream<Uint8Array> | null> {
    let response: Response
    if (this.transportAbort === abortController)
      this.openState = { tag: 'awaiting-headers', controller: abortController }
    try {
      response = await ssePromise
    } catch {
      // Its wire was dropped already: what the open carried goes as that wire's outbox does (see `flushOutbox`).
      if (this.transportAbort !== abortController) this.requeue(stage.movedOutbox)
      else this.failOpen(stage, abortController, { kind: 'lost' })
      return null
    }
    // A late response belongs to the wire that sent the request.
    if (this.transportAbort !== abortController) {
      abortController.abort()
      return null
    }
    const answer = readAnswer(response, 'event-stream')
    const refusedBy = telefuncEndOf(answer)
    if (refusedBy) {
      this.failOpen(stage, abortController, refusedBy)
      return null
    }
    // A login page or an app's HTML fallback, also behind a followed redirect, is no event stream.
    if (answer.tag === 'refused' || answer.tag === 'tooLarge') {
      this.failOpen(stage, abortController, {
        kind: 'open-refused',
        reason: response.ok
          ? `The server answered the SSE connection with ${answer.answer}, not an event stream`
          : `Server rejected SSE connection with ${answer.answer}`,
        retryAfterMs: answer.retryAfterMs,
      })
      return null
    }
    assert(response.body)
    this.openState = { tag: 'starting-reader', controller: abortController }
    return response.body
  }

  /** The streaming upload POST, its metadata alone, aborted with the wire's `abortController` or alone: the probe. */
  private openUpload(abortController: AbortController): StreamUpload {
    const abort = new AbortController()
    abortController.signal.addEventListener('abort', () => abort.abort(), { once: true })
    const body = createPushReadableStream<Uint8Array<ArrayBuffer>>()
    // Metadata header first — the server classifies the POST by it; `streamRequest: true`
    // makes it emit `reconciled` inline (the body never ends, can't defer to body-end).
    body.push(encodeSseRequestMetadata({ connId: this.connId, streamRequest: true }))
    const fetch = this.postAndRead(body.readable, abort.signal, { duplex: 'half' })
    // The POST ends with its body or when cut on the way; `ended` handles its rejection if openStream exits.
    const upload = { body, abort, ended: answerOf(fetch) }
    this.streamRequest = { tag: 'probing', upload }
    void this.readUploadEnd(upload, abortController)
    return upload
  }

  /** The server acknowledged `upload`, the probe of the wire `abortController` aborts: what it reads from it reaches the
   *  server as it is sent. An acknowledgement on a wire the page left, or of a probe dropped, moves nothing. */
  private acknowledgeUpload(upload: StreamUpload, abortController: AbortController): void {
    const probing = this.streamRequest
    if (this.transportAbort !== abortController || probing.tag !== 'probing' || probing.upload !== upload) return
    this.streamRequest = { tag: 'acknowledged', upload }
    this.moveToUpload()
  }

  /** An acknowledged probe takes the outbox once the batch POST and any refusal hold have ended. */
  private moveToUpload(): void {
    const state = this.streamRequest
    if (state.tag !== 'acknowledged' || this.flushing || this.held.length > 0) return
    this.flushScheduler.cancel()
    this.folded = null
    this.dropHeld()
    const waiting = this.takeOutbox()
    const { upload } = state
    const { body } = upload
    this.streamRequest = { tag: 'active', upload }
    for (const entry of waiting) {
      const frame = this.serialize(entry)
      body.push(encodeU32(frame.byteLength))
      body.push(frame)
      this.handed(frame)
    }
    this.lossy.repath()
    this.settleDrained()
    this.owner.onTransportHeadroom(this)
  }

  /** Fall back to batch POSTs when the upload ends before carrying frames, unless its answer requires a new wire. */
  private async readUploadEnd(upload: StreamUpload, abortController: AbortController): Promise<void> {
    const answer = await upload.ended
    const state = this.streamRequest
    if (this.transportAbort !== abortController || state.tag === 'idle' || state.tag === 'failed') return
    if (state.upload !== upload) return
    const probeOnly = state.tag !== 'active'
    // An unanswered probe leaves the next wire free to try streaming again.
    if (answer === null && probeOnly) {
      this.streamRequest = { tag: 'idle' }
      this.owner.onTransportBatched(this)
      return
    }
    const asksAgain =
      answer === null || telefuncEndOf(answer) !== undefined || (answer.tag === 'refused' && asksLater(answer.status))
    // An ordinary response to the probe means this connection should keep batching.
    if (!asksAgain && probeOnly) {
      this.streamRequest = { tag: 'failed' }
      this.owner.onTransportBatched(this)
      return
    }
    if (!asksAgain && answer.tag !== 'expected') this.streamRequest = { tag: 'failed' }
    this.abandonActiveTransport()
    this.owner.onTransportClosed(this, endOf(answer))
  }

  /** The downstream didn't open: what the reconcile took goes back to the outbox, and the wire closes. `answer`: what the
   *  server answered with, where it answered. */
  private failOpen(stage: SseInitialBatchStage, abortController: AbortController, answer: TransportEnd): void {
    this.rollbackInitialBatch(stage)
    this.closeStreamRequest()
    abortController.abort()
    this.openState = IDLE
    this.owner.onTransportClosed(this, answer)
  }

  /** Dispatches the downstream's events until it ends; `onOpenAck` runs as the upload's acknowledgement arrives. */
  private async readEvents(reader: SseEventStreamReader, abortController: AbortController, onOpenAck: () => void) {
    const pair = pairPublishes()
    /** What the stream's last event says ended the wire, where the server decided its end; a loss where none says. */
    let end: TransportEnd | undefined
    try {
      while (true) {
        const raw = await reader.readNextEntry()
        if (!raw) break
        // Once the page left this wire, its stream takes nothing of the wire in use.
        if (this.transportAbort === abortController) {
          this.took.bytes += raw.byteLength
          this.took.at = performance.now()
        }
        const ended = this.dispatchEvent(raw, pair, abortController, onOpenAck)
        if (ended === null) continue
        end = ended.end
        break
      }
    } catch {
      // A failed read ends the wire as its end does.
    } finally {
      reader.cancel()
      // Only the active reader can clear the transport's state.
      if (this.transportAbort === abortController) {
        this.closeStreamRequest()
        this.openState = IDLE
        // Abort any outstanding batch so the next wire can send its outbox.
        abortController.abort()
      }
      // Abandoned controllers are owned by a successor transport — don't notify closed.
      if (!this.abandonedControllers.has(abortController)) this.owner.onTransportClosed(this, end)
    }
  }

  /** Dispatches the frames of one downstream event; where one ends the wire, what its END says ended it. */
  private dispatchEvent(
    raw: Uint8Array<ArrayBuffer>,
    pair: ReturnType<typeof pairPublishes>,
    abortController: AbortController,
    onOpenAck: () => void,
  ): { end: TransportEnd | undefined } | null {
    if (isOneFrame(raw)) return this.dispatchEventFrame(raw, pair, abortController, onOpenAck)
    for (const bytes of messageFrames(raw)) {
      const ended = this.dispatchEventFrame(bytes, pair, abortController, onOpenAck)
      if (ended !== null) return ended
    }
    return null
  }

  private dispatchEventFrame(
    bytes: Uint8Array<ArrayBuffer>,
    pair: ReturnType<typeof pairPublishes>,
    abortController: AbortController,
    onOpenAck: () => void,
  ): { end: TransportEnd | undefined } | null {
    const frame = decode(bytes)
    if (frame.tag === TAG.END) return { end: endOfWire(frame.refusal) }
    if (frame.tag === TAG.STREAM_REQUEST_OPEN_ACK) {
      onOpenAck()
    } else if (frame.tag === TAG.RECEIPT_REQ) {
      if (this.transportAbort === abortController) this.oweReceipt(performance.now())
    } else if (frame.tag === TAG.RECEIPT) {
      // One for more than the wire sent ends it, as an unreadable frame does.
      if (this.transportAbort === abortController && !this.lossy.receipt(frame, performance.now()))
        return { end: undefined }
    } else if (frame.tag === TAG.PONG) {
      if (this.transportAbort !== abortController) return null
      this.heartbeat?.resetPong()
      this.owner.onTransportPong(frame.ended)
    } else {
      const paired = pair(frame)
      if (paired)
        this.owner.onTransportFrame(paired, this, bytes.byteLength, this.abandonedControllers.has(abortController))
    }
    return null
  }

  /** Send RECONCILE and its buffered frames together so a refused open can return them to the outbox. */
  private stageInitialBatch(): SseInitialBatchStage {
    const reconcileBatch = this.owner.stageInitialReconcileBatch()
    const initialFrames: OutboundFrame[] = []
    initialFrames.push(reconcileBatch.reconcileFrame)
    const movedBufferedFrames = reconcileBatch.movedBufferedFrames
    // Sequenced frames replay after RECONCILED: sent now, they'd pass a POST in flight, making its frames duplicates.
    const movedOutbox = this.takeOutbox().filter(isWindowRefresh)
    // A receipt tells of the wire before: the next one asks anew.
    this.receipt = null
    // So does what waited behind a failed try on a wire before, however that wire ended.
    this.dropHeld()
    for (const { frame } of movedOutbox) initialFrames.push({ kind: 'data', frame })
    for (const frame of movedBufferedFrames) initialFrames.push(frame)
    return { initialFrames, movedOutbox, movedBufferedFrames }
  }

  private rollbackInitialBatch(stage: SseInitialBatchStage): void {
    if (stage.movedOutbox.length === 0 && stage.movedBufferedFrames.length === 0) return
    const now = performance.now()
    const movedBuffered: OutboxEntry[] = stage.movedBufferedFrames.map((entry) => ({
      frame: entry.frame,
      deadline: this.getFrameDeadline(entry.kind, now),
      queuedAt: now,
    }))
    this.requeue(stage.movedOutbox.concat(movedBuffered))
  }

  /** Empties the outbox, and returns what it held. */
  private takeOutbox(): OutboxEntry[] {
    const entries = this.outbox
    this.outbox = []
    this.outboxBytes = 0
    this.creditWindows.clear()
    return entries
  }

  /** Takes what the next POST carries from the head of the outbox, in bytes as its body goes on the wire (its metadata,
   *  and four bytes of length before each frame): entries while the body comes to less than `postBytes`, which one may
   *  pass, and never past the connection's `ssePostLimit`, except a first entry larger alone, which goes alone. A replay
   *  that refills the outbox goes so too. The data of a channel the server hasn't confirmed since a loss goes in POSTs
   *  of its own, so that a refusal or a cut of it takes no other channel's data with it. */
  private takeOutboxHead(): OutboxEntry[] {
    const cut = this.newPostCut()
    let bytes = 0
    for (const { frame } of this.outbox) {
      if (!this.joins(cut, frame)) break
      if (frame[0] === TAG.WINDOW) this.creditWindows.delete(readU16(frame, 1))
      bytes += frame.byteLength
    }
    if (cut.count === this.outbox.length) return this.takeOutbox()
    this.outboxBytes -= bytes
    return this.outbox.splice(0, cut.count)
  }

  private newPostCut(): PostCut {
    return { count: 0, body: encodeSseRequestMetadata({ connId: this.connId }).byteLength, carries: null }
  }

  /** Whether `frame` joins the POST `cut` builds, which then carries it. */
  private joins(cut: PostCut, frame: Uint8Array): boolean {
    const size = U32_SIZE + frame.byteLength
    // An ask goes with the values it follows, past the target: it asks about them.
    const fits = frame[0] === TAG.RECEIPT_REQ ? cut.body + size <= this.owner.ssePostLimit : this.fits(cut, size)
    if (!fits) return false
    if (isSequencedTag(frame[0]!)) {
      const ix = readU16(frame, 1)
      const of = this.owner.isStalled(ix) ? ix : 'others'
      if (cut.carries !== null && cut.carries !== of) return false
      cut.carries = of
    }
    cut.body += size
    cut.count++
    return true
  }

  /** Whether `size` more bytes go in the POST `cut` builds: while it is short of `postBytes`, which the last may pass,
   *  never past the connection's `ssePostLimit`, except as its first entry, which goes alone whatever its size. */
  private fits(cut: PostCut, size: number): boolean {
    return cut.count === 0 || (cut.body < this.postBytes && cut.body + size <= this.owner.ssePostLimit)
  }

  /** Takes ownership of `entries` and puts them back at the head of the outbox. */
  private requeue(entries: OutboxEntry[]): void {
    const kept: OutboxEntry[] = []
    for (const entry of entries.reverse()) {
      // An ask is its POST's own: the carrier asks anew behind what goes again.
      if (entry.frame[0] === TAG.RECEIPT_REQ) continue
      // A receipt not taken is owed again, written anew as it goes, unless a newer one is.
      if (entry.frame[0] === TAG.RECEIPT) {
        if (this.receipt !== null && this.receipt !== entry) continue
        this.receipt = entry
      }
      // A WINDOW queued since carries its limit and last seq further.
      if (entry.frame[0] === TAG.WINDOW) {
        const ix = readU16(entry.frame, 1)
        if (this.creditWindows.has(ix)) continue
        this.creditWindows.set(ix, entry)
      }
      kept.push(entry)
    }
    this.outbox = kept.reverse().concat(this.outbox)
    this.outboxBytes += bytesOf(kept)
  }

  private async flushOutbox(): Promise<void> {
    const wire = this.transportAbort
    // Leave a browser connection free for the unanswered open request.
    if (wire === null || this.openState.tag === 'awaiting-headers' || this.flushing) return
    if (this.outbox.length === 0 && !this.lossy.hasReady()) return
    this.postOutBytes = 0
    const now = performance.now()
    const lastPostStartedAt = this.lastPostStartedAt
    // Every POST starts the throttle, whatever made it go: the next waits for it.
    this.lastPostStartedAt = now
    this.takeLossy()
    const queued = this.takeOutboxHead()
    if (queued.length === 0) {
      // We restore the previous value because no POST goes: the lossy value `hasReady()` saw was replaced by a newer
      // one the window refuses.
      this.postOutBytes = null
      this.lastPostStartedAt = lastPostStartedAt
      return
    }
    this.flushScheduler.cancel()
    const head = this.foldHeading(queued)
    this.folded = null
    try {
      const body = encodeSseRequest(
        { connId: this.connId },
        queued.slice(head?.count ?? 0).map(this.serialize),
        head?.blob,
      )
      this.postOutBytes = body.size
      for (const { frame } of queued) this.handed(frame)
      const reconcile = queued.some(({ frame }) => frame[0] === TAG.RECONCILE)
      if (reconcile) this.owner.onTransportReconcileSent(this, body.size)
      const answer = await this.answerOn(this.postWithDeadline(body, wire.signal), wire)
      this.settlePost(answer, { queued, bytes: body.size, startedAt: now, reconcile })
    } finally {
      this.postOutBytes = null
      if (this.barrierTurn) this.barrierTurn()
      else {
        this.moveToUpload()
        this.flushNextOrDrain()
      }
      this.owner.onTransportHeadroom(this)
    }
  }

  /** Where the frames `post` carried go, by its answer: the server's once answered, else again on this wire or the next. */
  private settlePost(answer: HttpAnswer | null | 'left', post: BatchPost): void {
    const { queued } = post
    // Its wire ended already: what the POST carried goes as that wire's outbox does (stageInitialBatch). A window
    // refresh goes again whatever it was answered: its limit is cumulative.
    if (answer === 'left') return this.requeue(queued.filter(isWindowRefresh))
    if (answer?.tag === 'expected') {
      this.lastPostMs = performance.now() - post.startedAt
      this.sizePosts(post.bytes, this.lastPostMs)
      this.uplink.roundTrips.postAnswered(performance.now() - oldestQueuedAt(queued))
      if (post.reconcile) this.owner.onTransportAnswered(this)
      return
    }
    const before = this.transmitted - bytesOf(queued) - U32_SIZE * queued.length
    // Any other answer came from what read none of it: its frames count again as they go again.
    if (answer !== null) this.transmitted = before
    this.lossy.unsent(before)
    // Telefunc's own: the server no longer has the wire, ended a channel or the page's session, or isn't served so.
    // Nothing of it is counted as a refusal of the data.
    const refusedBy = telefuncEndOf(answer)
    if (refusedBy) {
      this.requeue(queued)
      this.abandonActiveTransport()
      this.owner.onTransportClosed(this, refusedBy)
      return
    }
    if (answer?.tag === 'tooLarge') {
      this.owner.onTransportTooLarge(post.bytes)
      this.postBytes = Math.min(this.postBytes, this.owner.ssePostLimit)
      // Refused whole, for its size: the server has none of it, and its frames go again in smaller POSTs, once the
      // wait the answer asked for is out.
      if (queued.length > 1) {
        if (answer.retryAfterMs > 0) this.hold(queued, answer.retryAfterMs)
        else this.requeue(queued)
        return
      }
    }
    this.settleRefused(answer, queued)
  }

  /** Where the frames of a POST go that the server refused, or never answered: on this wire where only the data of
   *  channels it ended or stalled channels' data is lost, else to the next wire. */
  private settleRefused(answer: HttpAnswer | null, queued: OutboxEntry[]): void {
    const counted = countedAnswer(answer)
    // Every channel whose data it refused ended: the wire goes on without that data.
    if (
      counted !== null &&
      !this.owner.onTransportRefused(
        queued.map(({ frame }) => frame),
        counted,
      )
    ) {
      return this.requeue(queued.filter((entry) => !isSequenced(entry)))
    }
    const cause = stalledPostCause(answer)
    if (cause !== null && this.carriesStalledOnly(queued)) {
      return this.hold(
        queued,
        Math.max(this.owner.onStalledPostLost(cause), answer?.tag === 'refused' ? (answer.retryAfterMs ?? 0) : 0),
      )
    }
    this.requeue(queued)
    this.abandonActiveTransport()
    this.owner.onTransportClosed(this, endOf(answer))
  }

  /** Whether `queued` carries sequenced data, all of channels whose data the server hasn't confirmed since a loss. */
  private carriesStalledOnly(queued: OutboxEntry[]): boolean {
    const stalledOrUnsequenced = (entry: OutboxEntry) =>
      !isSequenced(entry) || this.owner.isStalled(readU16(entry.frame, 1))
    return queued.some(isSequenced) && queued.every(stalledOrUnsequenced)
  }

  /** Delay the retry for data the server still lacks and keep subsequent data for the same channels behind it. */
  private hold(queued: OutboxEntry[], wait: number): void {
    this.requeue(queued.filter((entry) => !isSequenced(entry)))
    const held = queued.filter((entry) => isSequenced(entry) && this.owner.stillOwed(entry.frame))
    // What its channels sent since, queued or held, waits behind it: the server drops a seq below one it has.
    const ixs = new Set(held.map(({ frame }) => readU16(frame, 1)))
    const waiting = held.concat(this.held)
    let keep = 0
    for (const entry of this.outbox) {
      if (isSequenced(entry) && ixs.has(readU16(entry.frame, 1))) {
        waiting.push(entry)
        this.outboxBytes -= entry.frame.byteLength
      } else {
        this.outbox[keep++] = entry
      }
    }
    this.outbox.length = keep
    this.held = waiting
    const until = performance.now() + wait
    if (this.held.length === 0 || (this.heldWait !== null && until <= this.heldWait.until)) return
    this.stopHeldWait()
    this.heldWait = { timer: setTimeout(() => this.releaseHeld(), wait), until }
  }

  private stopHeldWait(): void {
    if (this.heldWait === null) return
    clearTimeout(this.heldWait.timer)
    this.heldWait = null
  }

  /** The wait ended: what the server still lacks goes back to the head of the outbox. */
  private releaseHeld(): void {
    this.heldWait = null
    const held = this.held.filter((entry) => this.owner.stillOwed(entry.frame))
    this.held = []
    this.requeue(held)
    this.moveToUpload()
    if (this.streamRequest.tag === 'active') return
    if (this.outbox.length > 0) void this.flushOutbox()
    else this.flushNextOrDrain()
  }

  /** The held data goes with its wire, as the next one opens, or with the barrier that leaves it: the next wire's replay
   *  sends what the server lacks. */
  private dropHeld(): void {
    this.stopHeldWait()
    this.held = []
  }

  /** Sizes next POSTs to what this one's rate carries in `SSE_POST_TARGET_MS`, unless it was quicker and not full. */
  private sizePosts(bytes: number, ms: number): void {
    if (ms < SSE_POST_TARGET_MS && bytes < this.postBytes) return
    this.postBytes = Math.min(
      this.owner.ssePostLimit,
      SSE_POST_MAX_BYTES,
      Math.max(SSE_POST_MIN_BYTES, (bytes * SSE_POST_TARGET_MS) / Math.max(1, ms)),
    )
  }

  headroom(): number {
    return this.streamRequest.tag === 'active' ? Infinity : this.postBytes - (this.postOutBytes ?? 0) - this.outboxBytes
  }

  /** A batch POST out past its deadline is given up, as a wire that missed its pong: its wire reconnects, resending what
   *  it carried. */
  private async postWithDeadline(body: Blob, wireSignal: AbortSignal): Promise<Response> {
    const post = new AbortController()
    const abort = () => post.abort()
    const deadline = setTimeout(abort, SSE_POST_FLOOR_MS + (body.size * 1000) / SSE_POST_MIN_BYTES_PER_S)
    wireSignal.addEventListener('abort', abort, { once: true })
    try {
      return await this.postAndRead(body, post.signal)
    } finally {
      clearTimeout(deadline)
      wireSignal.removeEventListener('abort', abort)
    }
  }

  /** After a POST: the outbox goes next, or those waiting for the drain are told it's empty. */
  private flushNextOrDrain(): void {
    if (this.outbox.length > 0) {
      // As in `sendFrame`: a frame whose deadline passed while the POST was out goes now, as does a whole POST.
      const now = performance.now()
      if (this.headroom() <= 0 || this.outbox.some(({ deadline }) => deadline <= now)) void this.flushOutbox()
      else this.scheduleFlush()
      return
    }
    if (this.lossy.hasReady()) return this.roomWanted()
    if (this.held.length === 0) this.settleDrained()
  }

  /** A PING still held at its deadline goes alone: the next POST would bring it past the server's ping deadline. */
  private unholdPing(entry: OutboxEntry): void {
    setTimeout(
      () => {
        const at = this.outbox.indexOf(entry)
        if (!this.flushing || at === -1) return
        this.outbox.splice(at, 1)
        this.outboxBytes -= entry.frame.byteLength
        void this.sendPingAlone(entry.frame)
      },
      Math.max(0, entry.deadline - performance.now()),
    )
  }

  /** Every request this transport makes. Its senders differ only in what they send and what
   *  a failure means to them, so that is all they say. */
  private post(
    body: BodyInit,
    signal: AbortSignal | undefined,
    extra?: { accept?: string; duplex?: 'half'; keepalive?: true },
  ): Promise<Response> {
    const headers: Record<string, string> = {
      ...this.userHeaders,
      'Content-Type': 'application/octet-stream',
      [REQUEST_KIND_HEADER]: REQUEST_KIND.SSE,
    }
    if (extra?.accept) headers.Accept = extra.accept
    return this.fetchImpl(getMarkedRequestUrl(getWireUrl(this.telefuncUrl), REQUEST_KIND.SSE), {
      method: 'POST',
      headers,
      body,
      signal,
      keepalive: extra?.keepalive,
      // @ts-ignore duplex is not yet in TypeScript's RequestInit
      duplex: extra?.duplex,
    })
  }

  /** The answer to a POST that went on `wire`, read; null where none came. `left` where the page left that wire
   *  meanwhile: an answer, however late, says nothing of the wire after it, so this is where it stops, before the size
   *  it would teach, the refusal it would count and the round trip it would sample. */
  private async answerOn(request: Promise<Response>, wire: AbortController): Promise<HttpAnswer | null | 'left'> {
    const answer = await answerOf(request)
    return wire === this.transportAbort ? answer : 'left'
  }

  /** Chrome reports a POST whose response is left unread as canceled. */
  private async postAndRead(body: BodyInit, signal: AbortSignal, extra?: { duplex: 'half' }): Promise<Response> {
    const response = await this.post(body, signal, extra)
    await response.arrayBuffer()
    return response
  }

  /** A PING that passes the POST out, alone. Its answer goes to the decision every POST's goes to: a refusal is counted
   *  (`onTransportRefused`), and ends the wire as a refused POST does. Only for the wire it went on; a network failure
   *  is the heartbeat's deadline to notice. */
  private async sendPingAlone(frame: Uint8Array<ArrayBuffer>): Promise<void> {
    const wire = this.transportAbort
    if (wire === null) return
    this.handed(frame)
    const answer = await this.answerOn(
      this.postAndRead(encodeSseRequest({ connId: this.connId }, [frame]), wire.signal),
      wire,
    )
    if (answer === 'left' || answer === null || answer.tag === 'expected') return
    const counted = countedAnswer(answer)
    if (counted !== null && !this.owner.onTransportRefused([frame], counted)) return
    this.abandonActiveTransport()
    this.owner.onTransportClosed(this, endOf(answer))
  }

  /** For the barrier, which cannot wait for the next flush and is delivered either way: it is neither split nor sent
   *  again. Telefunc's own answer ends the wire as a batch POST's does; any other, or none, is swallowed, since the
   *  barrier may have arrived. */
  private async sendStandalonePost(frames: Uint8Array<ArrayBuffer>[]): Promise<void> {
    if (!this.hasWire()) return
    const wire = this.transportAbort
    assert(wire)
    for (const frame of frames) this.handed(frame)
    const answer = await this.answerOn(
      this.postAndRead(encodeSseRequest({ connId: this.connId }, frames), wire.signal),
      wire,
    )
    const refusedBy = telefuncEndOf(answer)
    if (!refusedBy) return
    this.abandonActiveTransport()
    this.owner.onTransportClosed(this, refusedBy)
  }

  /** Its data held behind a refused POST's retry: what its channel sends meanwhile waits behind it. */
  holds(ix: number): boolean {
    return this.held.length > 0 && this.held.some((entry) => isDataOf(entry, ix))
  }

  /** Not the control frames waiting for the next POST: a channel out of credit with only those waiting was starved. */
  bufferedAmount(): number {
    if (this.streamRequest.tag === 'active') return this.streamRequest.upload.body.bufferedAmount
    let bytes = 0
    for (const { frame } of this.outbox) if (isSequencedTag(readTag(frame))) bytes += frame.byteLength
    return bytes
  }

  private scheduleFlush(): void {
    if (this.outbox.length === 0 || !this.hasWire()) return
    let earliest = Infinity
    for (const entry of this.outbox) if (entry.deadline < earliest) earliest = entry.deadline
    this.flushScheduler.schedule(earliest)
  }

  private getFrameDeadline(kind: OutboundFrameKind, now: number): number {
    switch (kind) {
      case 'reconcile':
        return now + SSE_RECONCILE_DEADLINE_MS
      case 'control':
      case 'urgent-flow-control':
        return now
      case 'heartbeat':
        return now + this.heartbeatFlushDelayMs
      case 'flow-control':
      case 'acknowledgement':
      case 'ack':
      case 'data':
        // From the last POST's start: a frame coming as that POST's credit returns would hold the next one longer.
        return Math.max(now + this.postIdleFlushDelayMs, this.lastPostStartedAt + this.flushThrottleMs)
    }
  }

  dropQueued(ix: number): void {
    this.held = this.held.filter((entry) => !isDataOf(entry, ix))
    const dropped = this.outbox.filter((entry) => isDataOf(entry, ix))
    if (dropped.length === 0) return
    this.outbox = this.outbox.filter((entry) => !isDataOf(entry, ix))
    this.outboxBytes -= bytesOf(dropped)
  }

  abandonActiveTransport(): void {
    const abortController = this.transportAbort
    if (!abortController) return
    this.openState = IDLE
    // The abandoned controller still owns the upload and aborts it when the next wire takes over.
    if (this.streamRequest.tag !== 'failed') this.streamRequest = { tag: 'idle' }
    this.closeAbandonedTransport()
    this.abandonedStream = abortController
    this.abandonedControllers.add(abortController)
    this.settleDrained()
  }

  closeAbandonedTransport(): void {
    const abortController = this.abandonedStream
    if (!abortController) return
    this.abandonedStream = null
    abortController.abort()
  }

  applyReconciledSettings(ctrl: ReconciledPayload): void {
    this.flushThrottleMs = ctrl.sseFlushThrottle
    this.postIdleFlushDelayMs = ctrl.ssePostIdleFlushDelay
  }

  sendPing(frame: Uint8Array<ArrayBuffer>, now = false): void {
    if (!this.hasWire()) return
    this.sendFrame({ kind: now ? 'control' : 'heartbeat', frame })
  }

  /** Its PINGs wait for a POST as long as the ping deadline allows the page to hold them. */
  attachHeartbeat(heartbeat: Heartbeat): void {
    this.heartbeat = heartbeat
    this.heartbeatFlushDelayMs = heartbeatHold(heartbeat.intervalMs, CHANNEL_TRANSPORT.SSE)
  }

  detachHeartbeat(): void {
    this.heartbeat?.stop()
    this.heartbeat = null
  }

  drained(): Promise<void> {
    if (!this.hasWire() || (!this.flushing && this.outbox.length === 0 && this.held.length === 0))
      return Promise.resolve()
    return new Promise((resolve) => this.drainCallbacks.push(resolve))
  }

  private settleDrained(): void {
    for (const cb of this.drainCallbacks.splice(0)) cb()
  }

  dispose(): void {
    if (typeof window !== 'undefined') window.removeEventListener('pagehide', this.onPageHide)
    const abortController = this.transportAbort
    this.resetOpenState()
    this.flushScheduler.cancel()
    this.takeOutbox()
    this.receipt = null
    this.dropHeld()
    this.folded = null
    this.closeStreamRequest()
    this.lossy.close()
    // A wire still on as its connection ends closes for good, as a WebSocket's does with `WS_CLOSE_PAGE_LEFT`.
    if (abortController) {
      this.postClose()
      abortController.abort()
    }
    this.closeAbandonedTransport()
    this.settleDrained()
  }

  // ── Persistent client→server stream-request POST (half-duplex streaming body) ──

  /** The wire's upload ends: an active one with its body, so the server reads what it carried; a probe cut, as it
   *  carried nothing. `failed` stays the connection's. */
  private closeStreamRequest(): void {
    const state = this.streamRequest
    if (state.tag === 'active') state.upload.body.close()
    else if (state.tag === 'probing' || state.tag === 'acknowledged') state.upload.abort.abort()
    else return
    this.streamRequest = { tag: 'idle' }
  }
}

function oldestQueuedAt(entries: readonly OutboxEntry[]): number {
  let oldest = Infinity
  for (const { queuedAt } of entries) if (queuedAt < oldest) oldest = queuedAt
  return oldest
}

function bytesOf(entries: readonly OutboxEntry[]): number {
  let bytes = 0
  for (const { frame } of entries) bytes += frame.byteLength
  return bytes
}

/** Whether `entry` holds a data frame of channel `ix`. */
function isDataOf(entry: OutboxEntry, ix: number): boolean {
  return isSequenced(entry) && readU16(entry.frame, 1) === ix
}

function isSequenced({ frame }: OutboxEntry): boolean {
  return isSequencedTag(frame[0])
}

function isWindowRefresh({ frame }: OutboxEntry): boolean {
  return frame[0] === TAG.WINDOW || frame[0] === TAG.MSG_WINDOW
}

/** `onChunk`: each read that carried any of an event, so an event taking longer than the pong deadline to arrive shows
 *  the wire alive meanwhile; `partway` where the read ended inside one. */
function createSseEventStreamReader(
  reader: ReadableStreamDefaultReader<Uint8Array<ArrayBuffer>>,
  abortController: AbortController,
  onChunk: (bytes: number, partway: boolean) => void,
): {
  cancel: () => void
  readNextEntry: () => Promise<Uint8Array<ArrayBuffer> | null>
} {
  const sse = new SseEvents()
  const ready = new Fifo<Uint8Array<ArrayBuffer>>()
  let cancelled = false

  const cancel = () => {
    if (cancelled) return
    cancelled = true
    reader.cancel().catch(() => {})
  }

  abortController.signal.addEventListener('abort', cancel, { once: true })

  const onEvent = (event: Uint8Array<ArrayBuffer>) => ready.push(event)

  /** The next event, or `null` once the stream ended; a failed read rejects. */
  const readNextEntry = async (): Promise<Uint8Array<ArrayBuffer> | null> => {
    while (true) {
      const event = ready.shift()
      if (event !== undefined) return event
      const { done, value } = await reader.read()
      if (done) return null
      if (sse.push(value, onEvent)) onChunk(value.byteLength, sse.partway)
    }
  }

  return { cancel, readNextEntry }
}

/** The answer to `request`, read; null where none came. */
async function answerOf(request: Promise<Response>): Promise<HttpAnswer | null> {
  try {
    return readAnswer(await request, 'ok')
  } catch {
    return null
  }
}

/** Why a wire ends whose batch POST got `answer`: null where none came, a dropped connection. */
function endOf(answer: HttpAnswer | null): TransportEnd {
  if (answer === null || answer.tag === 'expected') return { kind: 'lost' }
  if (answer.tag === 'refused' || answer.tag === 'tooLarge')
    return { kind: 'payload-refused', answer: answer.answer, retryAfterMs: answer.retryAfterMs }
  const end = telefuncEndOf(answer)
  assert(end)
  return end
}

function stalledPostCause(answer: HttpAnswer | null): string | null {
  if (answer === null) return 'The request carrying it got no answer'
  if (answer.tag === 'refused' && asksLater(answer.status))
    return `The server refused what the page sent with ${answer.answer}`
  return null
}

/** What a refusal counted against the data it carried names (`onTransportRefused`); null where it isn't one: a
 *  refusal that asks for later, Telefunc's own, or none. */
function countedAnswer(answer: HttpAnswer | null | 'left'): string | null {
  if (answer === null || answer === 'left') return null
  if (answer.tag === 'tooLarge') return answer.answer
  if (answer.tag === 'refused') return asksLater(answer.status) ? null : answer.answer
  return null
}
