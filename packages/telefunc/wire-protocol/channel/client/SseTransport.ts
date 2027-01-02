export { SseTransport }

import { assert } from '../../../utils/assert.js'
import { getHttpBaseUrl } from '../../../utils/getHttpBaseUrl.js'
import { isBrowser } from '../../../utils/isBrowser.js'
import { ProtocolViolationError, assertProtocol } from '../../wire/protocolViolation.js'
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
  WIRE_GATHER_BYTES,
} from '../../constants.js'
import { heartbeatHold } from '../../wire/pingDeadline.js'
import {
  U32_SIZE,
  concatAll,
  encodeU32,
  encodeLengthPrefixedBlob,
  encodeSseRequest,
  encodeSseRequestMetadata,
} from '../../wire/envelope.js'
import { createPushReadableStream, type PushReadableStream } from '../../../utils/pushReadableStream.js'
import { PathEstimate } from '../../flowControl/PathEstimate.js'
import { countsFrontier, eventBytes, recordBytes } from '../../wire/carrierBytes.js'
import { REQUEST_KIND, REQUEST_KIND_HEADER } from '../../wire/requestKind.js'
import type { Session } from './Session.js'
import { decode, encode, isOneFrame, messageFrames, type DecodedFrame } from '../../wire/frame.js'
import { Fragments } from '../../wire/fragments.js'
import { StreamSender } from '../../wire/StreamSender.js'
import { TAG, isPublishBody, isSequencedTag } from '../../wire/tags.js'
import { SEQ_OFFSET, readTag, readU16, readU32 } from '../../wire/header.js'
import { pairPublishes } from './pairPublishes.js'
import { WireLink } from './WireLink.js'
import type { ReconciledPayload } from '../../wire/payloads.js'
import { DeadlineScheduler } from './DeadlineScheduler.js'
import { SseEvents } from '../../wire/SseEvents.js'
import { Fifo } from '../../../utils/Fifo.js'
import { randomUuid } from '../../../utils/randomUuid.js'
import { reportUncaught } from '../../../utils/reportUncaught.js'
import type { OutboundFrame, OutboundFrameKind } from './ClientConnection.js'
import type { SseTransportOwner, TransportEnd } from './WireLifecycle.js'
import type { UpgradeSource } from './Upgrade.js'
import type { Heartbeat } from './Heartbeat.js'
import { asksLater, endOfWire, readAnswer, refusedAnswer, telefuncEndOf, type HttpAnswer } from '../../readAnswer.js'

type OutboxEntry = { frame: Uint8Array<ArrayBuffer>; deadline: number }

/** A POST body built ahead from the outbox's first entries, `entries`. */
type OutboxFold = { blob: Blob; entries: OutboxEntry[] }

type SseInitialBatchStage = {
  initialFrames: OutboundFrame[]
  movedBufferedFrames: OutboundFrame[]
}

/** A wire's streaming upload POST: its body, what aborts it alone, and its end: its answer, null where none came. */
type StreamUpload = {
  body: PushReadableStream<Uint8Array<ArrayBuffer>>
  abort: AbortController
  ended: Promise<HttpAnswer | null>
  /** What sends the wire's frames on it, as the request reads them and the path's room allows. */
  sender: StreamSender
}

type SseEventStreamReader = ReturnType<typeof createSseEventStreamReader>

/** What reads a wire's events: its link, which counts them for its receipts, and what pairs and assembles its frames. */
type EventsRead = { link: WireLink; pair: ReturnType<typeof pairPublishes>; fragments: Fragments }

type OpenState =
  | { tag: 'idle' }
  | { tag: 'deferred'; timer: ReturnType<typeof setTimeout> }
  | { tag: 'opening' | 'awaiting-headers' | 'open'; controller: AbortController }

const IDLE: OpenState = { tag: 'idle' }

/** The frames a batch POST carries, those of them that ride, and the demands among them. */
type OutboxHead = { queued: OutboxEntry[]; rode: OutboxEntry[]; ask: OutboxEntry | null }

/** A batch POST: its frames, its body's size, when it started, and whether it carried a
 *  RECONCILE. */
type BatchPost = OutboxHead & { bytes: number; startedAt: number; reconcile: boolean }

/** The outbox split for a POST: the data it takes, and what is left. */
type OutboxSplit = { taken: OutboxEntry[]; left: OutboxEntry[] }

/** A POST as `SseTransport.takeOutboxHead` fills it: its body's bytes, its metadata among them,
 *  and its frames. */
type PostFill = { body: number; frames: number }

/** What `SseTransport.foldOutbox` adds to the next POST's body at a time. */
const SSE_FOLD_BYTES = 1024 * 1024

type SseTransportOptions = {
  session: Session
  fetchImpl: typeof fetch
  userHeaders: Record<string, string> | undefined
  owner: SseTransportOwner
}

/** The SSE transport: an event stream down, batch POSTs or one streaming POST up. */
class SseTransport implements UpgradeSource {
  private readonly session: Session
  private readonly fetchImpl: typeof fetch
  private readonly userHeaders: Record<string, string> | undefined
  private readonly owner: SseTransportOwner
  readonly type = CHANNEL_TRANSPORT.SSE
  readonly carriesReconcileInOpen = true
  /** Each wire's own, so a POST still in flight for a wire that died isn't dispatched on the next one. */
  private connId = randomUuid()
  private flushThrottleMs = SSE_FLUSH_THROTTLE_MS
  /** The link of the wire last opened: none before the first. */
  private currentLink: WireLink | null = null
  get link(): WireLink {
    assert(this.currentLink !== null)
    return this.currentLink
  }
  /** Expected wait in ms for a riding frame, including the batch heartbeat hold. */
  get rideMs(): number {
    return (this.heartbeat?.intervalMs ?? CHANNEL_PING_INTERVAL_MS) + this.batchHoldMs
  }
  get batchHoldMs(): number {
    return this.streamRequest.tag === 'active' ? 0 : this.heartbeatFlushDelayMs
  }
  heartbeat: Heartbeat | null = null
  private openState: OpenState = IDLE
  private abandonedStream: AbortController | null = null
  /** When the wire's uplink last moved bytes, a read of its upload, a receipt of more of it or a batch POST the server
   *  took, and when its downlink did, a read of its event stream. */
  private uplinkMovedAt = Number.NEGATIVE_INFINITY
  private downlinkMovedAt = Number.NEGATIVE_INFINITY
  private readonly abandonedControllers = new WeakSet<AbortController>()
  private outbox: OutboxEntry[] = []
  /** The RECEIPTs that ride the next POST, causing none: feedback nobody waits on. */
  private carried: OutboxEntry[] = []
  /** Data whose POST failed or was refused, waiting out `heldWait` (`hold`). */
  private held: OutboxEntry[] = []
  /** The one wait of the held data, for the whole wire: its timer releases it at `until`. */
  private heldWait: { timer: ReturnType<typeof setTimeout>; until: number } | null = null
  private readonly flushScheduler = new DeadlineScheduler(() => {
    void this.flushOutbox()
  })
  /** A frame's deadline passed, a whole POST is held or a channel's credit ran out
   *  (`demanding`): the outbox goes at the `TaskEnd` run after the one that raised it
   *  (`endTask`), so that a receipt the stream's reads still queued in this task owe shares its
   *  POST rather than taking one of its own. */
  private postDue: 'no' | 'raised' | 'due' = 'no'
  /** The timers that send a PING held past its deadline alone (`unholdPing`). */
  private readonly pingHolds = new Set<ReturnType<typeof setTimeout>>()
  /** Bytes pushed to the outbox since `foldOutbox` last folded: when to fold, not what. */
  private unfolded = 0
  /** The next POST's body, as far as `foldOutbox` built it. */
  private folded: OutboxFold | null = null
  private lastPostStartedAt = Number.NEGATIVE_INFINITY
  /** When the latest request the server answered on this wire left: the server heard of the wire no earlier. */
  private lastHeardAt = 0
  /** What a batch POST is sized to carry: what its bytes take `SSE_POST_TARGET_MS` to cross at the rate the last ones did. */
  private postBytes = SSE_POST_MIN_BYTES
  /** The batch POST out, null with none out: its body's bytes, 0 till it is encoded. */
  private batch: { bytes: number } | null = null
  /** `sealing`: the frame `seal` ended the uplink with, in batch POSTs, waits at the end of the outbox, and goes in the
   *  POST that takes everything else the wire holds (`takeOutboxHead`). `ended`: it went, on the upload (`last` null)
   *  or in a POST, and the wire sends no more data or receipts; after a POST, only the bare PINGs of `sealingPing` go,
   *  till that POST settles without going again for its size or the wire ends. Till then, the receipts of what the
   *  page reads go ahead of it, so that the server's room for the wire goes on freeing; a POST that gives the frame
   *  back (`requeue`) leaves it to go again. */
  private uplinkEnd:
    | { tag: 'open' }
    | { tag: 'sealing'; last: OutboxEntry }
    | { tag: 'ended'; last: OutboxEntry | null } = { tag: 'open' }
  /** Till the batch POST that carries `last` settles, answered or failed, the timer of the next bare PING, which keeps
   *  the server's ping deadline off the wire. */
  private sealingPing: ReturnType<typeof setTimeout> | null = null
  /** A batch POST is out. */
  private get flushing(): boolean {
    return this.batch !== null
  }
  /** The frames in `outbox`. */
  private outboxBytes = 0
  private postIdleFlushDelayMs = SSE_POST_IDLE_FLUSH_DELAY_MS
  private heartbeatFlushDelayMs = heartbeatHold(CHANNEL_PING_INTERVAL_MS, CHANNEL_TRANSPORT.SSE)
  private drainCallbacks: Array<() => void> = []
  /** Use batch POSTs until the upload is acknowledged and any outstanding batch finishes. */
  private streamRequest:
    | { tag: 'idle' }
    | { tag: 'probing'; upload: StreamUpload }
    | { tag: 'acknowledged'; upload: StreamUpload }
    | { tag: 'active'; upload: StreamUpload }
    | { tag: 'failed' } = { tag: 'idle' }

  constructor({ session, fetchImpl, userHeaders, owner }: SseTransportOptions) {
    this.session = session
    this.fetchImpl = fetchImpl
    this.userHeaders = userHeaders
    this.owner = owner
    // Browsers need HTTPS to stream a request body.
    const inBrowser = isBrowser() || 'importScripts' in globalThis
    // A worker made from a Blob has no base URL: the app's own `fetch` completes the path.
    const { protocol } = new URL(session.url, getHttpBaseUrl() ?? 'https://unknown')
    if (inBrowser && protocol === 'http:') this.streamRequest = { tag: 'failed' }
  }

  /** Ends the wire's uplink with `last`, behind everything it holds, at once: on the streaming
   *  upload, behind what its lanes hold; in batch POSTs, in the one that takes the last of the
   *  outbox and of the held data. From here the wire sends only its link's receipts ahead of
   *  `last`: its demands moved with the swap, and its heartbeat stops. A bare PING each
   *  interval keeps the server from taking it for dead while its `BARRIER` POST waits for an
   *  answer. */
  seal(last: Uint8Array<ArrayBuffer>): void {
    const pingIntervalMs = this.heartbeat?.intervalMs ?? CHANNEL_PING_INTERVAL_MS
    this.detachHeartbeat()
    if (this.streamRequest.tag === 'active') {
      this.uplinkEnd = { tag: 'ended', last: null }
      assert(this.flushing === false)
      assert(this.outbox.length === 0)
      const { upload } = this.streamRequest
      this.streamRequest = { tag: 'idle' }
      // The body ends once the last frame went behind all the upload holds.
      upload.sender.seal(last, () => upload.body.close())
      this.settleDrained()
      return
    }
    // An upload not yet carrying anything goes: the outbox's frames go in batch POSTs.
    this.closeStreamRequest()
    const entry = { frame: last, deadline: performance.now() }
    this.uplinkEnd = { tag: 'sealing', last: entry }
    this.outbox.push(entry)
    this.outboxBytes += last.byteLength
    void this.flushOutbox()
    // Even with the `BARRIER` POST out, as a proxy may hold it past the server's ping deadline.
    this.scheduleSealingPing(this.lastHeardAt, pingIntervalMs)
  }

  /** A bare PING an interval after `from`, then each interval. */
  private scheduleSealingPing(from: number, intervalMs: number): void {
    assert(this.uplinkEnd.tag !== 'open')
    this.sealingPing = setTimeout(
      () => {
        this.sealingPing = null
        // A wire that ended meanwhile pings no more.
        if (this.transportAbort === null) return
        void this.sendPingAlone(encode.ping())
        this.scheduleSealingPing(performance.now(), intervalMs)
      },
      Math.max(0, from + intervalMs - performance.now()),
    )
  }

  /** A request that left at `sentAt` reached the server, whose ping deadline runs from no earlier than then. */
  private heardFrom(sentAt: number): void {
    this.lastHeardAt = Math.max(this.lastHeardAt, sentAt)
  }

  private stopSealingPing(): void {
    if (this.sealingPing === null) return
    clearTimeout(this.sealingPing)
    this.sealingPing = null
  }

  start(): void {
    assert(this.openState.tag === 'idle')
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
    // Its open, upload and reader end with it, and say nothing: what the open carried goes again with the next wire's
    // RECONCILE and replay.
    this.abandonedControllers.add(abortController)
    this.closeStreamRequest()
    abortController.abort()
    this.settleDrained()
  }

  /** Now while a batch POST is out or held data waits to go again (`hold`): each ends by a deadline of its own. */
  get uplinkActiveAt(): number {
    return this.batch !== null || this.heldWait !== null ? performance.now() : this.uplinkMovedAt
  }

  get downlinkActiveAt(): number {
    return this.downlinkMovedAt
  }

  hasWire(): boolean {
    return this.transportAbort !== null
  }

  isConnecting(): boolean {
    return this.openState.tag !== 'idle' && this.openState.tag !== 'open'
  }

  sendFrame(frame: OutboundFrame): void {
    if (this.streamRequest.tag === 'active') return this.streamRequest.upload.sender.send(frame.frame)
    const now = performance.now()
    const own = this.getFrameDeadline(frame.kind, now)
    const deadline = frame.released ? Math.min(own, now + SSE_RECONCILE_DEADLINE_MS) : own
    const entry = { frame: frame.frame, deadline }
    if (this.held.length > 0 && isSequenced(entry)) {
      const ix = readU16(entry.frame, 1)
      if (this.held.some((held) => isDataOf(held, ix))) {
        this.held.push(entry)
        return
      }
    }
    this.outbox.push(entry)
    this.outboxBytes += frame.frame.byteLength
    this.unfolded = (this.outbox.length === 1 ? 0 : this.unfolded) + frame.frame.byteLength
    if (this.flushing) {
      this.foldOutbox()
      if (frame.kind === 'heartbeat') this.unholdPing(entry)
    }
    // A timer pending is for the earliest deadline queued before this frame: only this frame's can come earlier.
    if (this.flushScheduler.pending && this.hasWire()) this.flushScheduler.schedule(deadline)
    else this.scheduleFlush()
    // A whole POST is held: it goes without waiting out the throttle, which would cap an upload
    // at a POST per throttle. It goes as the task ends, with the demands its frames raised.
    if (deadline <= now || this.headroom() <= 0) {
      if (this.postDue === 'no') this.postDue = 'raised'
      this.link.touchTaskEnd()
    }
  }

  /** The link of a new wire: its RECEIPTs and RECEIPT_REQs go as its other frames do. */
  private newLink(): WireLink {
    // A wire the page left sends nothing on the next: its receipts say what that one read. What
    // the page sends waits for a batch POST, till its upload carries it.
    const link: WireLink = new WireLink({
      path: new PathEstimate(this.flushThrottleMs),
      send: (frame, kind) => {
        if (this.link === link && this.uplinkEnd.tag !== 'ended') this.sendFrame({ kind, frame })
      },
      endTask: () => {
        if (this.link === link) this.endTask()
      },
      dataWaits: (ix) => {
        const { streamRequest } = this
        return streamRequest.tag === 'active' && streamRequest.upload.sender.waiting.hasWaiting(ix)
      },
      // A batch POST takes the demands behind the data it carries (`takeDemands`).
      takesDemands: () => this.takesDemands,
    })
    return link
  }

  /** As the task ends, behind the demands and the receipt it raised: what the upload was
   *  handed, or a POST due. */
  private endTask(): void {
    const { streamRequest } = this
    const uploads = streamRequest.tag !== 'idle' && streamRequest.tag !== 'failed'
    if (uploads) streamRequest.upload.sender.endTask()
    if (this.postDue === 'no' && this.demanding) this.postDue = 'raised'
    if (this.postDue === 'raised') {
      this.postDue = 'due'
      return this.link.touchTaskEnd()
    }
    if (this.postDue === 'no') return
    this.postDue = 'no'
    void this.flushOutbox()
  }

  /** While a POST is out, folds the outbox into the next body a MiB at a time: the flush after copies only the rest. */
  private foldOutbox(): void {
    if (this.unfolded < SSE_FOLD_BYTES) return
    this.unfolded = 0
    const folded = this.foldHeading(this.outbox)
    const done = folded?.entries.length ?? 0
    // The entry `sendFrame` just pushed is in no fold.
    assert(this.outbox.length > done)
    const rest = this.outbox.slice(done).map(frameOf)
    this.folded = { blob: encodeLengthPrefixedBlob(rest, folded?.blob), entries: this.outbox.slice() }
  }

  /** The fold, if its entries head `entries`, in its order: the selector may skip or move any of them. */
  private foldHeading(entries: OutboxEntry[]): OutboxFold | null {
    const folded = this.folded
    if (folded === null || folded.entries.length > entries.length) return null
    return folded.entries.every((entry, i) => entries[i] === entry) ? folded : null
  }

  private async openStream(): Promise<void> {
    const startedAt = performance.now()
    this.connId = randomUuid()
    const link = (this.currentLink = this.newLink())
    const abortController = new AbortController()
    this.openState = { tag: 'opening', controller: abortController }
    const stage = this.stageInitialBatch()

    // The event stream and the upload's probe go together; frames go in batch POSTs until the server acknowledges it.
    const openBody = encodeSseRequest({ connId: this.connId, streamResponse: true }, stage.initialFrames.map(frameOf))
    const ssePromise = this.post(openBody, abortController.signal, { accept: 'text/event-stream' })
    const upload = this.streamRequest.tag === 'failed' ? null : this.openUpload(abortController)
    this.owner.onTransportReconcileSent(this, openBody.size)

    const body = await this.openDownstream(ssePromise, stage, abortController)
    if (!body || this.transportAbort !== abortController) return
    this.heardFrom(startedAt)
    this.owner.onTransportAnswered(this)
    void this.flushOutbox()

    const reader = createSseEventStreamReader(
      body.getReader() as ReadableStreamDefaultReader<Uint8Array<ArrayBuffer>>,
      abortController,
      () => {
        const now = performance.now()
        link.ingress.arrived(now)
        // Once the page left this wire, its stream says nothing of the wire in use. A sealed wire, its heartbeat
        // stopped, still says it moves: its FIN comes behind what it delivers.
        if (this.transportAbort !== abortController) return
        this.heartbeat?.noteReceived(now)
        this.downlinkMovedAt = now
      },
    )
    void this.readEvents(reader, link, abortController, () => {
      if (upload) this.acknowledgeUpload(upload, abortController)
    })
    if (this.transportAbort !== abortController) return
    this.openState = { tag: 'open', controller: abortController }
    this.owner.onTransportOpen(this, startedAt)
    void this.flushOutbox()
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
      if (this.transportAbort === abortController) this.failOpen(stage, abortController, { kind: 'lost' })
      return null
    }
    // A late response belongs to the wire that sent the request.
    if (this.transportAbort !== abortController) {
      abortController.abort()
      return null
    }
    const answer = readAnswer(response, 'text/event-stream')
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
    this.openState = { tag: 'opening', controller: abortController }
    return response.body
  }

  /** The streaming upload POST, its metadata alone, aborted with the wire's `abortController` or alone: the probe. */
  private openUpload(abortController: AbortController): StreamUpload {
    const { link } = this
    const abort = new AbortController()
    abortController.signal.addEventListener('abort', () => abort.abort(), { once: true })
    // As the request reads what it was handed, what it read left, and what waits for it goes;
    // out of the stream's own call, as it may be in the middle of a send.
    const body = createPushReadableStream<Uint8Array<ArrayBuffer>>(undefined, () => {
      if (abortController === this.transportAbort) this.heartbeat?.noteSent()
      queueMicrotask(() => this.onUploadRead(upload))
    })
    // Its metadata first, which the server classifies the POST by: `streamRequest: true` has it
    // acknowledge the upload with a STREAM_REQUEST_OPEN_ACK on the event stream.
    const asking = body.push(encodeSseRequestMetadata({ connId: this.connId, streamRequest: true }))
    // The POST ends with its body or when cut on the way; `ended` handles its rejection if openStream exits. Its records
    // count toward what the server's receipts say it read, a batch POST's don't, as a POST tried again would count twice.
    const upload: StreamUpload = {
      body,
      abort,
      ended: this.postAndRead(body.readable, abort.signal, { duplex: 'half' }),
      sender: new StreamSender({
        path: link.path,
        ...recordWriter(body),
        unitBytes: recordBytes,
        frameBytes: (size) => size - recordBytes(0),
        pingInterval: () => this.heartbeat?.intervalMs ?? CHANNEL_PING_INTERVAL_MS,
        rider: () => link.ingress.takeRider(),
        asking,
        touchTaskEnd: link.touchTaskEnd,
        // The request read all that waited: what waits for the drain went.
        onTaken: () => {
          if (this.streamRequest.tag === 'active') this.settleDrained()
        },
      }),
    }
    this.streamRequest = { tag: 'probing', upload }
    void this.readUploadEnd(upload, abortController)
    return upload
  }

  /** The request read what `upload` was handed: what waits for it goes, then what waits for room above it. */
  private onUploadRead(upload: StreamUpload): void {
    this.uplinkMovedAt = performance.now()
    // A read that took a record's length asks before the rest of the record is in.
    if (upload.body.bufferedAmount > 0) return
    upload.sender.asks()
    if (this.streamRequest.tag === 'active') this.owner.onTransportHeadroom(this)
  }

  /** The server acknowledged `upload`, the probe of the wire `abortController` aborts: what it reads from it reaches the
   *  server as it is sent. An acknowledgement on a wire the page left, or of a probe dropped, moves nothing. */
  private acknowledgeUpload(upload: StreamUpload, abortController: AbortController): void {
    const probing = this.streamRequest
    if (this.transportAbort !== abortController || probing.tag !== 'probing') return
    // A wire opens one probe.
    assert(probing.upload === upload)
    this.streamRequest = { tag: 'acknowledged', upload }
    this.moveToUpload()
  }

  /** An acknowledged probe takes the outbox once the batch POST and any refusal hold have ended. */
  private moveToUpload(): void {
    const state = this.streamRequest
    if (state.tag !== 'acknowledged' || this.flushing || this.held.length > 0) return
    this.flushScheduler.cancel()
    this.folded = null
    // A channel's drop may have emptied the held data before its wait ended.
    this.stopHeldWait()
    const waiting = this.takeOutbox().concat(this.carried.splice(0))
    const { upload } = state
    // Active once the upload holds them all: its sender, emptied partway, would otherwise tell a drain the rest went.
    for (const entry of waiting) upload.sender.send(entry.frame)
    this.streamRequest = { tag: 'active', upload }
    this.setFeedbackFloor()
    this.settleDrained()
    this.owner.onTransportHeadroom(this)
  }

  /** An upload that ends before it carries frames loses none: its wire goes on in batch POSTs, and the answer only says
   *  whether the next wire tries one again. The end of one that carries frames ends its wire. */
  private async readUploadEnd(upload: StreamUpload, abortController: AbortController): Promise<void> {
    const answer = await upload.ended
    const state = this.streamRequest
    if (this.transportAbort !== abortController || state.tag === 'idle' || state.tag === 'failed') return
    assert(state.upload === upload)
    const carriesFrames = state.tag === 'active'
    const streamed = carriesFrames && answer?.tag === 'expected'
    this.streamRequest = { tag: 'failed' }
    if (streamed || mayPassLater(answer)) this.streamRequest = { tag: 'idle' }
    if (!carriesFrames) return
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
    this.settleDrained()
    this.owner.onTransportClosed(this, answer)
  }

  /** Dispatches the downstream's events until it ends; `onOpenAck` runs as the upload's acknowledgement arrives. */
  private async readEvents(
    reader: SseEventStreamReader,
    link: WireLink,
    abortController: AbortController,
    onOpenAck: () => void,
  ) {
    const events: EventsRead = { link, pair: pairPublishes(), fragments: new Fragments() }
    /** What the stream's last event says ended the wire, where the server decided its end; a loss where none says. */
    let end: TransportEnd | undefined
    try {
      while (true) {
        const raw = await reader.readNextEntry()
        if (!raw) break
        const ended = this.dispatchEvent(raw, events, abortController, onOpenAck)
        if (ended === null) continue
        end = ended
        break
      }
    } catch (err) {
      // A failed read ends the wire as its end does; a malformed frame of the server's is also reported as uncaught.
      if (err instanceof ProtocolViolationError) reportUncaught(err)
    } finally {
      reader.cancel()
      // Only the active reader can clear the transport's state.
      if (this.transportAbort === abortController) {
        this.closeStreamRequest()
        this.openState = IDLE
        this.settleDrained()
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
    events: EventsRead,
    abortController: AbortController,
    onOpenAck: () => void,
  ): TransportEnd | null {
    if (countsFrontier(raw)) events.link.ingress.counted(eventBytes(raw.byteLength))
    if (isOneFrame(raw)) return this.dispatchEventFrame(raw, events, abortController, onOpenAck)
    for (const bytes of messageFrames(raw)) {
      const ended = this.dispatchEventFrame(bytes, events, abortController, onOpenAck)
      if (ended !== null) return ended
    }
    return null
  }

  private dispatchEventFrame(
    bytes: Uint8Array<ArrayBuffer>,
    { link, pair, fragments }: EventsRead,
    abortController: AbortController,
    onOpenAck: () => void,
  ): TransportEnd | null {
    let frame: DecodedFrame = decode(bytes)
    let routed: { index: number; seq: number } | null = null
    if (frame.tag === TAG.PIECE) {
      const assembled = fragments.add(frame, frame.piece)
      if (assembled === null) return null
      bytes = assembled.frame
      routed = assembled.head
      frame = decode(bytes)
      assertProtocol(routed !== null || !isPublishBody(frame.tag), 'publish body in pieces with no route')
    }
    if (frame.tag === TAG.END) {
      const end = endOfWire(frame.refusal)
      assertProtocol(end !== undefined, 'END with a refusal its server never writes')
      return end
    }
    if (frame.tag === TAG.RECEIPT) {
      const now = performance.now()
      const tookMore = link.path.receipt(frame, now)
      if (link === this.link && tookMore) this.uplinkMovedAt = now
      if (link === this.link && this.streamRequest.tag === 'active') {
        this.streamRequest.upload.sender.release()
        this.owner.onTransportHeadroom(this)
      }
      if (frame.rows.length === 0 && frame.released.length === 0) return null
    } else if (frame.tag === TAG.RECEIPT_REQ) {
      link.ingress.marked(frame)
      if (frame.demand === null) return null
    }
    if (frame.tag === TAG.STREAM_REQUEST_OPEN_ACK) {
      onOpenAck()
    } else if (frame.tag === TAG.PONG) {
      if (this.transportAbort !== abortController) return null
      this.owner.onTransportPong()
    } else {
      const paired = pair(frame, routed)
      if (paired) this.owner.onTransportFrame(paired, this, this.abandonedControllers.has(abortController))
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
    // The rest is the last wire's own: its receipts, and its channels' wants, which the RECONCILE declares.
    this.takeOutbox()
    this.carried = []
    // So does what waited behind a failed try on a wire before, however that wire ended.
    this.dropHeld()
    for (const frame of movedBufferedFrames) initialFrames.push(frame)
    return { initialFrames, movedBufferedFrames }
  }

  private rollbackInitialBatch(stage: SseInitialBatchStage): void {
    if (stage.movedBufferedFrames.length === 0) return
    const now = performance.now()
    const movedBuffered: OutboxEntry[] = stage.movedBufferedFrames.map((entry) => ({
      frame: entry.frame,
      deadline: this.getFrameDeadline(entry.kind, now),
    }))
    this.requeue(movedBuffered)
  }

  /** Empties the outbox, and returns what it held. */
  private takeOutbox(): OutboxEntry[] {
    const entries = this.outbox
    this.outbox = []
    this.outboxBytes = 0
    return entries
  }

  /** Isolate stalled data. Count metadata and record lengths against the POST limit (only a
   *  single oversized first entry may pass it). Budget data, then demands, then riders, but
   *  write riders ahead of demands; BARRIER goes last, once nothing else waits. */
  private takeOutboxHead(): OutboxHead {
    const metadata = encodeSseRequestMetadata({ connId: this.connId })
    const post: PostFill = { body: metadata.byteLength, frames: 0 }
    const sealing = this.sealingFrame
    const { taken, left } = this.takeOutboxData(post, sealing)
    const waits = (ix: number) => this.dataWaitsIn(left, ix)
    const ask = this.takeDemands(post, waits)
    const rode = this.takeRiders(post)
    const queued = taken.concat(rode)
    if (ask !== null) queued.push(ask)
    const leftBehind = this.carried.length > 0 || this.held.length > 0 || this.link.ingress.owes
    const sealsNow = sealing !== null && !leftBehind && left.length === 1 && left[0] === sealing
    if (sealsNow && this.fitsPost(post, U32_SIZE + sealing.frame.byteLength)) {
      left.pop()
      queued.push(sealing)
      this.uplinkEnd = { tag: 'ended', last: sealing }
    }
    this.outbox = left
    this.outboxBytes = bytesOf(left)
    return { queued, rode, ask }
  }

  /** The frame a sealing uplink ends with, null while it is open or once it ended. */
  private get sealingFrame(): OutboxEntry | null {
    if (this.uplinkEnd.tag !== 'sealing') return null
    return this.uplinkEnd.last
  }

  /** The outbox's frames that fit `post`, but `sealing`: the data of one stalled channel or of
   *  the others; and what is left. */
  private takeOutboxData(post: PostFill, sealing: OutboxEntry | null): OutboxSplit {
    const taken: OutboxEntry[] = []
    const left: OutboxEntry[] = []
    let carries: number | 'others' | null = null
    let dataEnded = false
    for (const entry of this.outbox) {
      if (entry === sealing) {
        left.push(entry)
        continue
      }
      const size = U32_SIZE + entry.frame.byteLength
      const fit = this.fitsPost(post, size)
      const sequenced = isSequenced(entry)
      if (sequenced && !dataEnded) {
        const ix = readU16(entry.frame, 1)
        const of = this.owner.isStalled(ix) ? ix : 'others'
        const postFull = post.frames > 0 && post.body >= this.postBytes
        const mixes = (carries ?? of) !== of
        dataEnded = !fit || postFull || mixes
        carries ??= of
      }
      if (!fit || (dataEnded && sequenced)) {
        left.push(entry)
        continue
      }
      taken.push(entry)
      post.body += size
      post.frames++
    }
    return { taken, left }
  }

  /** The RECEIPT_REQ that goes behind the data `post` takes, where it fits: it names each
   *  channel whose credit ran out once, but a channel out of bytes alone only once none of its
   *  data `waits` for a later POST (`Demands.take`). */
  private takeDemands(post: PostFill, waits: (ix: number) => boolean): OutboxEntry | null {
    let room = Number.POSITIVE_INFINITY
    if (post.frames > 0) room = this.owner.ssePostLimit - post.body - U32_SIZE
    const ask = this.link.demands.take(waits, room)
    if (ask === null) return null
    post.body += U32_SIZE + ask.byteLength
    post.frames++
    return { frame: ask, deadline: performance.now() }
  }

  /** Whether channel `ix`'s data waits for a later batch POST: among `entries`, or held. */
  private dataWaitsIn(entries: readonly OutboxEntry[], ix: number): boolean {
    const isData = (entry: OutboxEntry) => isDataOf(entry, ix)
    return entries.some(isData) || this.held.some(isData)
  }

  /** A demand makes a batch due. Held data suppresses that urgency for a byte-only demand on
   *  its channel. */
  private get demanding(): boolean {
    if (!this.takesDemands) return false
    const held = (ix: number) => this.held.some((entry) => isDataOf(entry, ix))
    return this.link.demands.pending(held)
  }

  /** Whether the next POST can take a demand. */
  private get demandReady(): boolean {
    return this.takesDemands && this.link.demands.ready((ix) => this.dataWaitsIn(this.outbox, ix))
  }

  /** The batch POSTs carry the uplink: they take its demands. */
  private get takesDemands(): boolean {
    return this.streamRequest.tag !== 'active'
  }

  /** The frames that ride `post`: the carried ones that fit, and the RECEIPT owed, built in the
   *  room left. */
  private takeRiders(post: PostFill): OutboxEntry[] {
    const rode: OutboxEntry[] = []
    const waits: OutboxEntry[] = []
    for (const entry of this.carried) {
      const size = U32_SIZE + entry.frame.byteLength
      if (!this.fitsPost(post, size)) {
        waits.push(entry)
        continue
      }
      rode.push(entry)
      post.body += size
      post.frames++
    }
    this.carried = waits
    // What doesn't fit of the RECEIPT owed rides the next POST. A POST's first frame always
    // fits (`fitsPost`): the receipt then takes at least what tells the server something new.
    const { ingress } = this.link
    let room = this.owner.ssePostLimit - post.body - U32_SIZE
    if (post.frames === 0) room = Math.max(room, ingress.leastRiderBytes)
    const rider = ingress.takeRider(room)
    if (rider !== null) {
      rode.push({ frame: rider, deadline: Number.POSITIVE_INFINITY })
      post.body += U32_SIZE + rider.byteLength
      post.frames++
    }
    return rode
  }

  /** Whether a frame of `size` fits `post`: a POST's first frame always does. */
  private fitsPost(post: PostFill, size: number): boolean {
    return post.frames === 0 || post.body + size <= this.owner.ssePostLimit
  }

  /** Takes ownership of `entries` and puts them back at the head of the outbox. */
  private requeue(entries: OutboxEntry[]): void {
    const { uplinkEnd } = this
    if (uplinkEnd.tag === 'ended' && uplinkEnd.last !== null && entries.includes(uplinkEnd.last))
      this.uplinkEnd = { tag: 'sealing', last: uplinkEnd.last }
    this.outbox = entries.concat(this.outbox)
    this.outboxBytes += bytesOf(entries)
  }

  private async flushOutbox(): Promise<void> {
    const wire = this.transportAbort
    if (wire === null || this.flushing || (this.outbox.length === 0 && !this.demandReady)) return
    // Leave a browser connection free for the unanswered open request.
    if (this.openState.tag === 'awaiting-headers') return
    this.flushScheduler.cancel()
    const { queued, rode, ask } = this.takeOutboxHead()
    // A sealed uplink's last frame alone, behind held data: it goes once that data went.
    if (queued.length === 0) return
    const batch = { bytes: 0 }
    this.batch = batch
    const now = performance.now()
    // Every POST, whatever made it go, starts the throttle a regular frame's next POST waits
    // out (`getFrameDeadline`).
    this.lastPostStartedAt = now
    const head = this.foldHeading(queued)
    this.folded = null
    try {
      const body = encodeSseRequest(
        { connId: this.connId },
        queued.slice(head?.entries.length ?? 0).map(frameOf),
        head?.blob,
      )
      batch.bytes = body.size
      const reconcile = queued.some(({ frame }) => frame[0] === TAG.RECONCILE)
      if (reconcile) this.owner.onTransportReconcileSent(this, body.size)
      const answer = await this.answerOn(this.postWithDeadline(body, wire.signal), wire)
      this.settlePost(answer, { queued, rode, ask, bytes: body.size, startedAt: now, reconcile })
    } finally {
      this.batch = null
      this.moveToUpload()
      // What waited for the room joins the outbox before the next POST takes it.
      this.owner.onTransportHeadroom(this)
      this.flushNextOrDrain()
    }
  }

  /** Where the frames `post` carried go, by its answer: the server's once answered, else again on this wire or the next. */
  private settlePost(answer: HttpAnswer | null | 'left', post: BatchPost): void {
    const { queued } = post
    // Its wire ended already: what the POST carried goes as that wire's outbox does (stageInitialBatch).
    if (answer === 'left') return
    const { uplinkEnd } = this
    const ended = uplinkEnd.tag !== 'open' && queued.at(-1) === uplinkEnd.last
    if (answer?.tag === 'expected') {
      if (ended) this.stopSealingPing()
      this.uplinkMovedAt = performance.now()
      this.heardFrom(post.startedAt)
      this.sizePosts(post.bytes, performance.now() - post.startedAt)
      if (post.reconcile) this.owner.onTransportAnswered(this)
      return
    }
    // Telefunc's own: the server no longer has the wire, ended a channel or the page's session, or isn't served so.
    // Nothing of it is counted as a refusal of the data.
    const refusedBy = telefuncEndOf(answer)
    if (refusedBy) {
      this.abandonActiveTransport()
      this.owner.onTransportClosed(this, refusedBy)
      return
    }
    // The POST that ends a sealed uplink may have reached the server whatever its answer, so it never goes again, nor
    // ends its wire, unless a proxy refused it for its size, which the server then never read. One that didn't arrive
    // leaves the uplink still, and no COMMITTED comes: the switch gives up once its patience is out (`Upgrade`).
    if (ended && !(answer?.tag === 'tooLarge' && queued.length > 1)) return this.stopSealingPing()
    if (answer?.tag === 'tooLarge') {
      this.owner.onTransportTooLarge(post.bytes)
      this.postBytes = Math.min(this.postBytes, this.owner.ssePostLimit)
      // Refused whole, for its size: the server has none of it, and its frames go again in
      // smaller POSTs, the data it still lacks once the wait the answer asked for is out; the
      // ones that rode ride again.
      if (queued.length > 1) {
        const rest = this.parkRiders(post)
        if (answer.retryAfterMs > 0) return this.hold(rest, answer.retryAfterMs)
        const owed = rest.filter((entry) => !isSequenced(entry) || this.owner.stillOwed(entry.frame))
        return this.requeue(owed)
      }
    }
    this.settleRefused(answer, post)
  }

  /** Where the frames of a POST go that the server refused, or never answered: on this wire where only the data of
   *  channels it ended or stalled channels' data is lost, else to the next wire. */
  private settleRefused(answer: HttpAnswer | null, post: BatchPost): void {
    const { queued } = post
    const counted = countedAnswer(answer)
    const frames = queued.map(({ frame }) => frame)
    // Every channel whose data it refused ended: the wire goes on without that data.
    if (counted !== null && !this.owner.onTransportRefused(frames, counted)) {
      return this.requeue(this.parkRiders(post).filter((entry) => !isSequenced(entry)))
    }
    const cause = stalledPostCause(answer)
    if (cause !== null && this.carriesStalledOnly(queued)) {
      return this.hold(
        this.parkRiders(post),
        Math.max(this.owner.onStalledPostLost(cause), answer?.tag === 'refused' ? answer.retryAfterMs : 0),
      )
    }
    this.abandonActiveTransport()
    this.owner.onTransportClosed(this, endOf(answer))
  }

  /** Puts the frames that rode `post` back to ride the next one, and returns the rest of what
   *  it carried but its demands: no receipt answers their mark, and the server grants as it
   *  reads the data again. */
  private parkRiders({ queued, rode, ask }: BatchPost): OutboxEntry[] {
    let rest = queued
    if (ask !== null) {
      this.link.path.forget(readU32(ask.frame, SEQ_OFFSET))
      rest = queued.filter((entry) => entry !== ask)
    }
    const [first] = rode
    if (first === undefined) return rest
    this.carried = rode.concat(this.carried)
    const start = rest.indexOf(first)
    assert(start !== -1)
    return rest.slice(0, start).concat(rest.slice(start + rode.length))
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

  /** The held data goes with its wire, as the next one opens: the next wire's replay sends what the server lacks. */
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

  /** Whether channel `ix`'s next data frame goes now, `ahead` bytes of data going before it: on the streaming upload,
   *  into its lane where that is empty, so that it takes its turn between the pieces of the other lanes' frames, else
   *  where the path has room; in batches, where a POST has room. */
  takes(ix: number, ahead = 0): boolean {
    const { streamRequest } = this
    if (streamRequest.tag !== 'active') return this.headroom() - ahead > 0
    return streamRequest.upload.sender.takes(ix, ahead)
  }

  takesLossy(ix: number, bytes: number): boolean {
    const { streamRequest } = this
    if (streamRequest.tag !== 'active') return this.headroom() > 0
    return streamRequest.upload.sender.takesLossy(ix, bytes)
  }

  waitsForRoom(): void {
    if (this.streamRequest.tag === 'active') this.streamRequest.upload.sender.waitsForRoom()
  }

  /** The data a batch POST takes now: a POST's worth past what is out and queued. */
  private headroom(): number {
    return this.postBytes - (this.batch?.bytes ?? 0) - this.outboxBytes
  }

  /** Abort a batch POST past its deadline. The refusal path decides what to retry. */
  private async postWithDeadline(body: Blob, wireSignal: AbortSignal): Promise<HttpAnswer | null> {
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
    // As in `sendFrame` and `endTask`: a frame whose deadline passed while the POST was out
    // goes now, as does a whole POST, or what a channel out of credit waits on.
    const now = performance.now()
    const isDue = ({ deadline }: OutboxEntry) => deadline <= now
    if (this.demanding || this.headroom() <= 0 || this.outbox.some(isDue)) void this.flushOutbox()
    else this.scheduleFlush()
    this.settleDrained()
  }

  /** A PING still held at its deadline goes alone: the next POST would bring it past the server's ping deadline. */
  private unholdPing(entry: OutboxEntry): void {
    const timer = setTimeout(
      () => {
        this.pingHolds.delete(timer)
        const at = this.outbox.indexOf(entry)
        if (!this.flushing || at === -1) return
        this.outbox.splice(at, 1)
        this.outboxBytes -= entry.frame.byteLength
        void this.sendPingAlone(entry.frame)
      },
      Math.max(0, entry.deadline - performance.now()),
    )
    this.pingHolds.add(timer)
  }

  /** Every request this transport makes. Its senders differ only in what they send and what
   *  a failure means to them, so that is all they say. */
  private async post(
    body: BodyInit,
    signal: AbortSignal | undefined,
    extra?: { accept?: string; duplex?: 'half' },
  ): Promise<Response> {
    const headers: Record<string, string> = {
      ...this.userHeaders,
      'Content-Type': 'application/octet-stream',
      [REQUEST_KIND_HEADER]: REQUEST_KIND.SSE,
    }
    if (extra?.accept) headers.Accept = extra.accept
    const wire = this.transportAbort
    const response = await this.fetchImpl(this.session.requestUrl(REQUEST_KIND.SSE), {
      method: 'POST',
      headers,
      body,
      signal,
      // @ts-ignore duplex is not yet in TypeScript's RequestInit
      duplex: extra?.duplex,
    })
    // The POST left once its answer came: one stuck behind the browser's connection cap, or one
    // that failed, sent nothing. One on a wire the page left says nothing of the wire after it.
    if (wire === this.transportAbort) this.heartbeat?.noteSent()
    return response
  }

  /** The answer to a POST that went on `wire`, read; null where none came. `left` where the page left that wire
   *  meanwhile: an answer, however late, says nothing of the wire after it, so this is where it stops, before the size
   *  it would teach, the refusal it would count and the round trip it would sample. */
  private async answerOn(
    request: Promise<HttpAnswer | null>,
    wire: AbortController,
  ): Promise<HttpAnswer | null | 'left'> {
    const answer = await request
    return wire === this.transportAbort ? answer : 'left'
  }

  private async postAndRead(
    body: BodyInit,
    signal: AbortSignal,
    extra?: { duplex: 'half' },
  ): Promise<HttpAnswer | null> {
    let reader: ReadableStreamDefaultReader<Uint8Array> | undefined
    try {
      const response = await this.post(body, signal, extra)
      const answer = readAnswer(response, 'text/plain')
      if (answer.tag !== 'expected' || !response.body) return answer
      // Chrome reports a POST whose response is left unread as canceled.
      reader = response.body.getReader()
      while (true) {
        const { done, value } = await reader.read()
        if (done) return answer
        if (value.byteLength === 0) continue
        reader.cancel().catch(() => {})
        return refusedAnswer(response)
      }
    } catch {
      return null
    } finally {
      reader?.releaseLock()
    }
  }

  /** A PING that passes the POST out, alone. Its answer goes to the decision every POST's goes to: a refusal is counted
   *  (`onTransportRefused`), and ends the wire as a refused POST does. Only for the wire it went on, till its last frame
   *  went: from then, the wire's FIN tells whether it still delivers. A network failure is the heartbeat's deadline to
   *  notice. */
  private async sendPingAlone(frame: Uint8Array<ArrayBuffer>): Promise<void> {
    const wire = this.transportAbort
    if (wire === null) return
    const sentAt = performance.now()
    const answer = await this.answerOn(
      this.postAndRead(encodeSseRequest({ connId: this.connId }, [frame]), wire.signal),
      wire,
    )
    if (answer === 'left' || answer === null) return
    if (answer.tag === 'expected') return this.heardFrom(sentAt)
    if (this.uplinkEnd.tag === 'ended') return
    const counted = countedAnswer(answer)
    if (counted !== null && !this.owner.onTransportRefused([frame], counted)) return
    this.abandonActiveTransport()
    this.owner.onTransportClosed(this, endOf(answer))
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
      case 'ack':
      case 'data':
        // From the last POST's start: a frame coming as that POST's credit returns would hold the next one longer.
        return Math.max(now + this.postIdleFlushDelayMs, this.lastPostStartedAt + this.flushThrottleMs)
    }
  }

  dropQueued(ix: number): void {
    if (this.streamRequest.tag === 'active') this.streamRequest.upload.sender.waiting.dropFrom(ix, 'start')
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
    this.stopSealingPing()
    // The abandoned controller still owns the upload and aborts it when the next wire takes over.
    if (this.streamRequest.tag !== 'failed') this.streamRequest = { tag: 'idle' }
    this.setFeedbackFloor()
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
    this.setFeedbackFloor()
  }

  /** How far apart the page expects the server's receipts to its marks: a throttle, as batch
   *  POSTs carry them, and 0 on the upload, which carries each as it is written. */
  private setFeedbackFloor(): void {
    let floor = this.flushThrottleMs
    if (this.streamRequest.tag === 'active') floor = 0
    this.link.path.setFeedbackFloor(floor)
  }

  sendPing(): void {
    if (!this.hasWire()) return
    this.sendFrame({ kind: 'heartbeat', frame: encode.ping() })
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
    if (this.isDrained()) return Promise.resolve()
    return new Promise((resolve) => this.drainCallbacks.push(resolve))
  }

  /** Nothing waits to go on the wire but a PING, which tells the server only that the wire
   *  lives, or no wire is left for it to go on. */
  private isDrained(): boolean {
    if (!this.hasWire()) return true
    const { streamRequest } = this
    const uploading = streamRequest.tag === 'active' && streamRequest.upload.sender.waiting.size > 0
    const queued = this.outbox.some(({ frame }) => readTag(frame) !== TAG.PING)
    return !this.flushing && !queued && this.held.length === 0 && !uploading && !this.demandReady
  }

  private settleDrained(): void {
    if (!this.isDrained()) return
    for (const cb of this.drainCallbacks.splice(0)) cb()
  }

  dispose(): void {
    const abortController = this.transportAbort
    this.resetOpenState()
    this.flushScheduler.cancel()
    for (const timer of this.pingHolds) clearTimeout(timer)
    this.pingHolds.clear()
    this.stopSealingPing()
    this.takeOutbox()
    this.dropHeld()
    this.folded = null
    this.closeStreamRequest()
    abortController?.abort()
    this.closeAbandonedTransport()
    this.settleDrained()
  }

  // ── Persistent client→server stream-request POST (half-duplex streaming body) ──

  /** The wire's upload ends: an active one with its body, so the server reads what it carried; a probe cut, as it
   *  carried nothing. `failed` stays the connection's. */
  private closeStreamRequest(): void {
    const state = this.streamRequest
    if (state.tag === 'idle' || state.tag === 'failed') return
    state.upload.sender.close()
    if (state.tag === 'active') state.upload.body.close()
    else state.upload.abort.abort()
    this.streamRequest = { tag: 'idle' }
    this.setFeedbackFloor()
    // What waited on the upload went with it, or with its barrier.
    if (state.tag === 'active') this.settleDrained()
  }
}

/** Writes an upload's records, each `frame` with its length ahead of it and a PIECE descriptor's `slice` behind it, a
 *  pass's in one chunk of its own: the request's reader may keep or transfer it, while the replay keeps the frames. */
function recordWriter(body: PushReadableStream<Uint8Array<ArrayBuffer>>): {
  write: (frame: Uint8Array<ArrayBuffer>, slice?: Uint8Array<ArrayBuffer>) => boolean
  flush: () => boolean
} {
  const parts: Uint8Array<ArrayBuffer>[] = []
  let bytes = 0
  const write = (frame: Uint8Array<ArrayBuffer>, slice?: Uint8Array<ArrayBuffer>) => {
    const record = frame.byteLength + (slice?.byteLength ?? 0)
    parts.push(encodeU32(record), frame)
    if (slice !== undefined) parts.push(slice)
    bytes += recordBytes(record)
    return bytes < WIRE_GATHER_BYTES
  }
  const flush = () => {
    const asks = body.push(concatAll(parts))
    parts.length = 0
    bytes = 0
    return asks
  }
  return { write, flush }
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

function frameOf({ frame }: { frame: Uint8Array<ArrayBuffer> }): Uint8Array<ArrayBuffer> {
  return frame
}

/** `onChunk`: each read that carried any of an event, so an event taking longer than the pong deadline to arrive shows
 *  the wire alive meanwhile. */
function createSseEventStreamReader(
  reader: ReadableStreamDefaultReader<Uint8Array<ArrayBuffer>>,
  abortController: AbortController,
  onChunk: () => void,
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
      if (sse.push(value, onEvent)) onChunk()
    }
  }

  return { cancel, readNextEntry }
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

/** Whether an upload that got `answer` may pass on a later wire: none came, its wire or its body was cut, or the answer
 *  asks for later. Any other answer would come again. */
function mayPassLater(answer: HttpAnswer | null): boolean {
  if (answer === null || answer.tag === 'retry') return true
  return answer.tag === 'refused' && asksLater(answer.status)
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
