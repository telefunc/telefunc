export { EventStream }

import { unrefTimer } from '../../../utils/unrefTimer.js'
import { createPushSink, type PushSink } from '../../../utils/pushReadable.js'
import { concat, textEncoder } from '../../wire/envelope.js'
import type { Receipt } from '../../wire/frame.js'
import { encodeSseEvent } from '../../wire/SseEvents.js'
import { StreamSender } from '../../wire/StreamSender.js'
import { TAG } from '../../wire/tags.js'
import { lossyOf, type BufferedWireQueue } from '../../flowControl/WireMux.js'
import { PathEstimate, eventBytes } from '../../flowControl/PathEstimate.js'
import { assert } from '../../../utils/assert.js'

/** An event is encoded and goes to its stream a slice of its frame at a time, so that each encoded piece is at most a
 *  slice's, while the frame itself stays with its sender. A multiple of 3, as base64 of such a slice joins the next
 *  one's. */
const SSE_EVENT_SLICE_BYTES = 48 * 1024

type EventStreamOptions = {
  useNodeStream: boolean
  onCancel: () => void
  /** The page's receipts' feedback floor till one says what it is (`PathEstimate`). */
  feedbackFloor: number
  pingInterval: number
}

type BeforeLetGo = { onLetGo: (() => void) | null; timer: ReturnType<typeof setTimeout> | undefined }

/** The event stream to the page, which its `StreamSender` sends to an event at a time. An event goes in chunks, as the
 *  stream asks, and nothing passes it once it started. */
class EventStream implements BufferedWireQueue {
  readonly stream: PushSink
  readonly path: PathEstimate
  private readonly sender: StreamSender
  /** The frames whose events go to the stream, the first from `offset` on: an event under way, and a publish's body,
   *  which follows its head's event before any other. */
  private readonly events: Uint8Array<ArrayBuffer>[] = []
  private offset = 0
  /** Runs once the stream took all that waited for it. */
  private onTaken: (() => void) | null = null
  /** Until `letGo`: the callback to run then, and, once closed, the timer that calls `letGo` after the page had time to
   *  read what is left. Null after `letGo`. */
  private beforeLetGo: BeforeLetGo | null = { onLetGo: null, timer: undefined }

  constructor({ useNodeStream, onCancel, feedbackFloor, pingInterval }: EventStreamOptions) {
    this.path = new PathEstimate(feedbackFloor)
    // Node yields to the other sockets before encoding queued events. A Web stream may ask from inside `enqueue`.
    const schedule = useNodeStream ? setImmediate : queueMicrotask
    const onTake = () =>
      schedule(() => {
        if (this.pushEvents()) this.sender.asks()
      })
    const onGone = () => {
      this.letGo()
      onCancel()
    }
    this.stream = createPushSink(useNodeStream, onGone, onTake)
    this.sender = new StreamSender({
      path: this.path,
      write: (frame, slice) => {
        this.events.push(slice === undefined ? frame : concat(frame, slice))
        return this.events.length === 1 && this.pushEvents()
      },
      unitBytes: eventBytes,
      pingInterval: () => pingInterval,
      asking: this.stream.push(textEncoder.encode(': open\n\n')),
      onTaken: () => {
        // The mux's wire sender registers it as the stream opens, before the stream can take anything.
        assert(this.onTaken !== null)
        this.onTaken()
      },
    })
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
    return this.streamBytes + this.sender.waiting.waitingBytes
  }

  waitsForRoom(): void {
    this.sender.waitsForRoom()
  }

  /** Takes the page's RECEIPT, which arrived at `at` on a carrier of `feedbackFloor`: what it read frees room. */
  receipt(receipt: Receipt, at: number, feedbackFloor: number): void {
    this.path.receipt(receipt, at, feedbackFloor)
    this.sender.release()
  }

  /** The encoded bytes queued ahead of a frame that goes at once. */
  private get streamBytes(): number {
    let left = -this.offset
    for (const frame of this.events) left += frame.byteLength
    return this.stream.bufferedAmount + encodedBytes(left)
  }

  /** Sends `frame` as its stream asks for it. The frame stays shared with the replay, so it's encoded a slice at a
   *  time. */
  send(frame: Uint8Array<ArrayBuffer>): void {
    this.sender.send(frame)
  }

  waitingPublishes(ix: number): number {
    return this.sender.waiting.publishesOf(ix)
  }

  dropWaitingPublishes(ix: number, keep: number, upTo?: number): void {
    this.sender.waiting.dropPublishes(ix, keep, upTo)
  }

  dropWaitingFrom(ix: number, from: 'publish' | 'start'): void {
    this.sender.waiting.dropFrom(ix, from)
  }

  /** Drops `ix`'s lossy frames that wait here. The stream has no byte of them yet: an event reaches it only once it
   *  starts. */
  dropUngiven(ix: number): number {
    const lossy = lossyOf(ix)
    this.sender.waiting.remove(lossy.drops)
    return lossy.count()
  }

  /** What waits goes no more: past a wire only lost, the page's reconnect gets it from its channels' replay, and it could
   *  wait here for as long as the socket stays open taking nothing. An end the server decided goes as the `last` event,
   *  after the event under way, which nothing passes once it started: what waits ended with the wire, but for the
   *  channels' ends decided before it (`ERROR`), which go ahead of it, so the page reads each channel's end as its
   *  server channel settled with it. What the stream then holds goes `letGoAfter` ms later, unless its page left
   *  before: a page that lives took it by then. */
  close(last: Uint8Array<ArrayBuffer> | null, letGoAfter: number): void {
    const waiting = this.sender.waiting.clear()
    if (last !== null) {
      while (this.events.length > 0) this.pushEvents()
      for (const frame of waiting) if (frame[0] === TAG.ERROR) this.stream.push(encodeSseEvent(frame))
      this.stream.push(encodeSseEvent(last))
    }
    this.events.length = 0
    this.stream.close()
    if (this.beforeLetGo !== null) this.beforeLetGo.timer = unrefTimer(setTimeout(() => this.letGo(), letGoAfter))
  }

  /** Pushes the events' chunks as far as the stream asks, at least one of an event under way: whether it asks for more
   *  with no event under way. */
  private pushEvents(): boolean {
    for (let frame = this.events[0]; frame !== undefined; frame = this.events[0]) {
      let asks: boolean
      do {
        const end = Math.min(frame.byteLength, this.offset + SSE_EVENT_SLICE_BYTES)
        asks = this.stream.push(encodeSseEvent(frame, this.offset, end))
        this.offset = end
      } while (asks && this.offset < frame.byteLength)
      if (this.offset < frame.byteLength) return false
      this.events.shift()
      this.offset = 0
      if (!asks) return false
    }
    return true
  }
}

/** What `bytes` of a frame take as base64url, unpadded. */
function encodedBytes(bytes: number): number {
  return Math.ceil((bytes * 4) / 3)
}
