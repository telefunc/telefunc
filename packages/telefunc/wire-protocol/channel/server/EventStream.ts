export { EventStream }

import { assert } from '../../../utils/assert.js'
import { unrefTimer } from '../../../utils/unrefTimer.js'
import { createPushSink, type PushSink } from '../../../utils/pushReadable.js'
import { textEncoder } from '../../wire/envelope.js'
import { encodeSseEvent } from '../../wire/SseEvents.js'
import { TAG } from '../../wire/tags.js'
import { CONTROL_LANE, WireMux, lossyOf, type BufferedWireQueue } from '../../flowControl/WireMux.js'

/** An event is encoded and goes to its stream a slice of its frame at a time, so that each encoded piece is at most a
 *  slice's, while the frame itself stays with its sender. A multiple of 3, as base64 of such a slice joins the next
 *  one's. */
const SSE_EVENT_SLICE_BYTES = 48 * 1024

type EventStreamOptions = {
  useNodeStream: boolean
  onCancel: () => void
}

type BeforeLetGo = { onLetGo: (() => void) | null; timer: ReturnType<typeof setTimeout> | undefined }

/** The event stream to the page: data waits for it to ask for more, each channel in its lane, the lanes taking turns an
 *  event at a time; the wire's own frames go at once, or as the event under way ends. An event goes in chunks, as the
 *  stream asks, and nothing passes it once it started. */
class EventStream implements BufferedWireQueue {
  readonly stream: PushSink
  /** What waits, by its encoded bytes. */
  private readonly waiting = new WireMux({ frameOf: (frame: Uint8Array<ArrayBuffer>) => frame, sizeOf: eventBytes })
  /** The frame whose event is going to the stream, and how far it went. */
  private current: { frame: Uint8Array<ArrayBuffer>; offset: number } | null = null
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
    return this.streamBytes + this.waiting.bytes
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
    const goes = lane === CONTROL_LANE || (this.takes && this.waiting.size === 0)
    if (goes && this.current === null) this.startEvent(frame)
    else this.waiting.push(frame, lane)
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

  /** Hands the stream what waits, as far as it asks: an event of each channel's lane in turn. A publish's body follows
   *  its head before any other event: the head keeps the turn till its event ended. */
  private handWaiting(): void {
    this.takes = true
    if (this.current !== null) this.pushChunks()
    this.waiting.turns((lane) => {
      if (!this.takes || this.current !== null) return 'held'
      const frame = this.waiting.shift(lane)
      assert(frame !== undefined)
      this.startEvent(frame)
      if (frame[0] !== TAG.PUBLISH_TO) return 'went'
      if (this.current !== null) return 'held'
      const body = this.waiting.shift(lane)
      assert(body !== undefined)
      this.startEvent(body)
      return 'went'
    })
    if (this.takes && this.waiting.size === 0) this.onTaken?.()
  }

  private startEvent(frame: Uint8Array<ArrayBuffer>): void {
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
    const control = this.waiting.lane(CONTROL_LANE)
    while (control !== undefined && control.length > 0) {
      this.takes = this.stream.push(encodeSseEvent(this.waiting.shift(CONTROL_LANE)!))
    }
    this.waiting.settle(CONTROL_LANE)
  }
}

/** What `bytes` of a frame take as base64url, unpadded. */
function encodedBytes(bytes: number): number {
  return Math.ceil((bytes * 4) / 3)
}

/** What `frame`'s event takes: its base64url and the 8 bytes around it. */
function eventBytes(frame: Uint8Array<ArrayBuffer>): number {
  return encodedBytes(frame.byteLength) + 8
}
