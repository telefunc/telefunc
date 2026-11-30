export { EventStream }

import { assert } from '../../../utils/assert.js'
import { unrefTimer } from '../../../utils/unrefTimer.js'
import { createPushSink, type PushSink } from '../../../utils/pushReadable.js'
import { textEncoder } from '../../wire/envelope.js'
import { encode, type Receipt } from '../../wire/frame.js'
import { pieceRoute } from '../../wire/fragments.js'
import { readU16, readU32, SEQ_OFFSET } from '../../wire/header.js'
import { encodeSseEvent } from '../../wire/SseEvents.js'
import { TAG } from '../../wire/tags.js'
import { WIRE_PIECE_MAX_BYTES, WIRE_PIECE_MIN_BYTES, WIRE_TURN_MS } from '../../constants.js'
import { CONTROL_LANE, WireMux, lossyOf, type BufferedWireQueue } from '../../flowControl/WireMux.js'
import { PathEstimate, countsFrontier, eventBytes as recordEventBytes } from '../../flowControl/PathEstimate.js'

/** An event is encoded and goes to its stream a slice of its frame at a time, so that each encoded piece is at most a
 *  slice's, while the frame itself stays with its sender. A multiple of 3, as base64 of such a slice joins the next
 *  one's. */
const SSE_EVENT_SLICE_BYTES = 48 * 1024

type EventStreamOptions = {
  useNodeStream: boolean
  onCancel: () => void
}

type BeforeLetGo = { onLetGo: (() => void) | null; timer: ReturnType<typeof setTimeout> | undefined }

/** The event stream to the page: data waits for it to ask for more and for the path's room, each channel in its lane,
 *  the lanes taking turns an event at a time; a frame larger than a turn goes in PIECE events. The wire's own frames go
 *  at once, or as the event under way ends. An event goes in chunks, as the stream asks, and nothing passes it once it
 *  started. */
class EventStream implements BufferedWireQueue {
  readonly stream: PushSink
  readonly path = new PathEstimate()
  /** Looks again while data waits for the path's room. */
  private timer: ReturnType<typeof setTimeout> | null = null
  /** What waits, by its encoded bytes. */
  private readonly waiting = new WireMux({ frameOf: (frame: Uint8Array<ArrayBuffer>) => frame, sizeOf: eventBytes })
  /** The frame whose event is going to the stream, and how far it went. */
  private current: { frame: Uint8Array<ArrayBuffer>; offset: number } | null = null
  /** A publish's body whose head's event is under way: it follows that event before any other. */
  private pendingBody: Uint8Array<ArrayBuffer> | null = null
  /** Whether the stream asks for more. */
  private takes: boolean
  /** Runs once the stream took all that waited for it. */
  private onTaken: (() => void) | null = null
  /** Until `letGo`: the callback to run then, and, once closed, the timer that calls `letGo` after the page had time to
   *  read what is left. Null after `letGo`. */
  private beforeLetGo: BeforeLetGo | null = { onLetGo: null, timer: undefined }

  constructor({ useNodeStream, onCancel }: EventStreamOptions) {
    // Node yields to the other sockets before encoding queued events. A Web stream may ask from inside `enqueue`.
    const schedule = useNodeStream ? setImmediate : queueMicrotask
    const onTake = () => schedule(() => this.handWaiting())
    const onGone = () => {
      this.letGo()
      onCancel()
    }
    this.stream = createPushSink(useNodeStream, onGone, onTake)
    // The page's receipts ride its batch POSTs till its streaming upload opens.
    this.path.feedback = 'batched'
    this.takes = this.stream.push(textEncoder.encode(': open\n\n'))
  }

  /** The bytes buffered in the stream: encoded copies of their frames, which nothing else accounts for. */
  get copiedBytes(): number {
    return this.stream.bufferedAmount
  }

  /** Runs `onLetGo` once the stream released what it holds (the page left, or the time `close` gave it ran out), or at
   *  once if it already did. */
  whenLetGo(onLetGo: () => void): void {
    if (this.beforeLetGo === null) return onLetGo()
    this.beforeLetGo.onLetGo = onLetGo
  }

  /** `onTaken` runs each time the stream took all that waited for it and asks for more. */
  whenTaken(onTaken: () => void): void {
    this.onTaken = onTaken
  }

  /** Aborts the stream, dropping what the page hasn't read, which also ends the response body it backs. */
  private letGo(): void {
    const { beforeLetGo } = this
    if (beforeLetGo === null) return
    this.beforeLetGo = null
    clearTimeout(beforeLetGo.timer)
    this.stream.abort()
    beforeLetGo.onLetGo?.()
  }

  /** The encoded bytes the stream holds, and those waiting for it to ask. */
  get heldBytes(): number {
    return this.streamBytes + this.waiting.waitingBytes
  }

  waitsForRoom(): void {
    const { path } = this
    const now = performance.now()
    if (path.marksDue(now, true)) this.send(path.mark(now))
  }

  /** Takes the page's RECEIPT, which arrived at `at`: what it read frees room. */
  receipt(receipt: Receipt, at: number): void {
    this.path.receipt(receipt, at)
    if (this.takes) this.handWaiting()
  }

  /** The encoded bytes queued ahead of a frame that goes at once. */
  get streamBytes(): number {
    const { current } = this
    return this.stream.bufferedAmount + (current === null ? 0 : encodedBytes(current.frame.byteLength - current.offset))
  }

  /** Queues data until the stream asks for it. The frame stays shared with the replay, so it's encoded a slice at a
   *  time. */
  send(frame: Uint8Array<ArrayBuffer>): void {
    const lane = this.waiting.laneOf(frame)
    if (lane === CONTROL_LANE && this.current === null) return this.startEvent(frame)
    this.waiting.push(frame, lane)
    if (lane !== CONTROL_LANE && frame[0] !== TAG.PUBLISH_TO && this.takes && this.current === null) this.handWaiting()
  }

  waitingPublishes(ix: number): number {
    return this.waiting.publishesOf(ix)
  }

  dropWaitingPublishes(ix: number, keep: number, upTo?: number): void {
    this.waiting.dropPublishes(ix, keep, upTo)
  }

  dropWaitingFrom(ix: number, from: 'publish' | 'start'): void {
    this.waiting.dropFrom(ix, from)
  }

  /** Drops `ix`'s lossy frames that wait here. The stream has no byte of them yet: an event reaches it only once it
   *  starts. */
  dropUngiven(ix: number): number {
    const lossy = lossyOf(ix)
    this.waiting.remove(lossy.drops)
    return lossy.count()
  }

  /** What waits goes no more: past a wire only lost, the page's reconnect gets it from its channels' replay, and it could
   *  wait here for as long as the socket stays open taking nothing. An end the server decided goes as the `last` event,
   *  after the event under way, which nothing passes once it started: what waits ended with the wire, but for the
   *  channels' ends decided before it (`ERROR`), which go ahead of it in the order they were decided, so the page reads
   *  each channel's end as its server channel settled with it. What the stream then holds goes `letGoAfter` ms later,
   *  unless its page left before: a page that lives took it by then. */
  close(last: Uint8Array<ArrayBuffer> | null, letGoAfter: number): void {
    if (this.timer !== null) clearTimeout(this.timer)
    this.timer = null
    const waiting = this.waiting.clear()
    if (last !== null) {
      while (this.current !== null) this.pushChunks()
      for (const frame of waiting) if (frame[0] === TAG.ERROR) this.stream.push(encodeSseEvent(frame))
      this.stream.push(encodeSseEvent(last))
    }
    this.current = null
    this.stream.close()
    if (this.beforeLetGo !== null) this.beforeLetGo.timer = unrefTimer(setTimeout(() => this.letGo(), letGoAfter))
  }

  /** Hands the stream what waits, as far as it and the path's room allow: an event of each channel's lane in turn. A
   *  publish's body follows its head before any other event: the head keeps the turn till its event ended. */
  private handWaiting(): void {
    if (this.timer !== null) clearTimeout(this.timer)
    this.timer = null
    this.takes = true
    if (this.current !== null) this.pushChunks()
    const { path } = this
    const turn = path.measured ? Math.max(WIRE_PIECE_MIN_BYTES, path.rate * WIRE_TURN_MS) : Number.POSITIVE_INFINITY
    const whole = Math.max(WIRE_PIECE_MAX_BYTES, path.measured ? path.rate * 1000 : 0)
    let blocked = false
    this.waiting.turns((lane) => {
      if (!this.takes || this.current !== null) return 'held'
      const room = () => path.room()
      const handing = this.waiting.take(lane, room, { turn, whole, pieces: true })
      if (handing === null) {
        blocked ||= this.waiting.lane(lane) !== undefined
        return 'passed'
      }
      const { head, body } = handing
      if (!handing.whole) {
        const route = pieceRoute(
          handing.unit,
          body ? { index: readU16(head, 1), seq: readU32(head, SEQ_OFFSET) } : null,
        )
        const slice = handing.unit.subarray(handing.at, handing.at + handing.n)
        this.startEvent(encode.piece(route.route, route.routeSeq, route.kind, handing.unit.byteLength, slice))
        return 'went'
      }
      this.startEvent(head)
      if (body === undefined) return 'went'
      if (this.current !== null) {
        this.pendingBody = body
        return 'held'
      }
      this.startEvent(body)
      return 'went'
    })
    const now = performance.now()
    if (path.marksDue(now, blocked)) this.send(path.mark(now))
    path.backlogged = blocked
    if (blocked && this.timer === null && path.measured)
      this.timer = unrefTimer(setTimeout(() => this.handWaiting(), path.drainsIn(WIRE_PIECE_MIN_BYTES)))
    if (this.takes && this.waiting.size === 0) this.onTaken?.()
  }

  private startEvent(frame: Uint8Array<ArrayBuffer>): void {
    if (countsFrontier(frame)) this.path.handed(recordEventBytes(frame.byteLength))
    this.current = { frame, offset: 0 }
    this.pushChunks()
  }

  /** Pushes the current event's next chunks, at least one, as far as the stream asks. What passes goes as the event
   *  ends. */
  private pushChunks(): void {
    const current = this.current
    assert(current !== null)
    const { frame } = current
    do {
      const start = current.offset
      const end = Math.min(frame.byteLength, start + SSE_EVENT_SLICE_BYTES)
      this.takes = this.stream.push(encodeSseEvent(frame, start, end))
      current.offset = end
    } while (this.takes && current.offset < frame.byteLength)
    if (current.offset < frame.byteLength) return
    this.current = null
    const body = this.pendingBody
    if (body !== null) {
      this.pendingBody = null
      return this.startEvent(body)
    }
    const control = this.waiting.lane(CONTROL_LANE)
    while (control !== undefined && control.length > 0) {
      const frame = this.waiting.shift(CONTROL_LANE)
      assert(frame !== undefined)
      if (countsFrontier(frame)) this.path.handed(recordEventBytes(frame.byteLength))
      this.takes = this.stream.push(encodeSseEvent(frame))
    }
    this.waiting.settle(CONTROL_LANE)
  }
}

/** What `bytes` of a frame take as base64url, unpadded. */
function encodedBytes(bytes: number): number {
  return Math.ceil((bytes * 4) / 3)
}

/** What `frame`'s event takes. */
function eventBytes(frame: Uint8Array<ArrayBuffer>): number {
  return recordEventBytes(frame.byteLength)
}
