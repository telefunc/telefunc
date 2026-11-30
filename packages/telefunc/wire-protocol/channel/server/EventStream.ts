export { EventStream }

import { Fifo } from '../../../utils/Fifo.js'
import { assert } from '../../../utils/assert.js'
import { unrefTimer } from '../../../utils/unrefTimer.js'
import { createPushSink, type PushSink } from '../../../utils/pushReadable.js'
import { WIRE_GATHER_BYTES } from '../../constants.js'
import { textEncoder } from '../../wire/envelope.js'
import { encode, ms32, stampReceiptSent } from '../../wire/frame.js'
import { encodeSseEvent } from '../../wire/SseEvents.js'
import { HEADER, readU16, writeHeader } from '../../wire/header.js'
import { TAG, isPublishBody, isSequencedTag, passesData } from '../../wire/tags.js'
import {
  countWaitingPublishes,
  droppingFrom,
  droppingLossy,
  droppingPublishes,
  type BufferedWireQueue,
} from '../../flowControl/server/waitingPublishes.js'
import { LossyCarrier, type LossyPath } from '../../flowControl/LossyCarrier.js'

/** An event is encoded and goes to its stream a slice of its frame at a time, so that each encoded piece is at most a
 *  slice's, while the frame itself stays with its sender. A multiple of 3, as base64 of such a slice joins the next
 *  one's. */
const SSE_EVENT_SLICE_BYTES = 48 * 1024
/** What an event adds around its frame's base64url. */
const EVENT_FRAMING_BYTES = 8

type EventStreamOptions = {
  useNodeStream: boolean
  /** How long its page gathers frames into one POST (`sseFlushThrottle`). */
  flushThrottleMs: number
  onCancel: () => void
}

type BeforeLetGo = { onLetGo: (() => void) | null; timer: ReturnType<typeof setTimeout> | undefined }

/** The event stream to the page: data waits for it to ask for more, and the frames that go at once pass that data. An
 *  event goes in chunks, as the stream asks, and nothing passes it once it started. */
class EventStream implements BufferedWireQueue, LossyPath {
  readonly stream: PushSink
  /** Paces the wire's lossy sends to what its page takes. */
  readonly carrier: LossyCarrier = new LossyCarrier(this)
  private readonly flushThrottleMs: number
  private waiting = new ChannelFrames()
  /** The frames that go at once, waiting for the event going to the stream to end. */
  private passing = new ChannelFrames()
  /** The bytes of the frames in `waiting` and `passing`. */
  private waitingBytes = 0
  /** The bytes of the frames given to the stream, as its page counts them: neither its opening comment nor its END. */
  private pushedBytes = 0
  /** The frame whose event is going to the stream, how far it went, and whether it is the body of `headStarted`. */
  private current: { frame: Uint8Array<ArrayBuffer>; offset: number; isBody: boolean } | null = null
  /** The newest event started in order where it is a publish's head, whose body comes next in order: a body at the
   *  front of `waiting` names no channel, only its head does. */
  private headStarted: Uint8Array<ArrayBuffer> | null = null
  /** Whether the stream asks for more. */
  private takes: boolean
  /** Runs once the stream took all that waited for it. */
  private onTaken: (() => void) | null = null
  /** Till the stream let go of what it holds (`letGo`): what runs then, and the timer that lets go of what the closed
   *  stream holds once its page had the time to take it. Null once it let go. */
  private beforeLetGo: BeforeLetGo | null = { onLetGo: null, timer: undefined }

  constructor({ useNodeStream, flushThrottleMs, onCancel }: EventStreamOptions) {
    this.flushThrottleMs = flushThrottleMs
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

  /** The events the stream holds: copies of their frames, which nothing else holds. */
  get copiedBytes(): number {
    return this.stream.bufferedAmount
  }

  /** `onLetGo` runs once the stream let go of what it holds, its page gone or past the time `close` gave it, at once
   *  where it did. */
  whenLetGo(onLetGo: () => void): void {
    if (this.beforeLetGo === null) return onLetGo()
    this.beforeLetGo.onLetGo = onLetGo
  }

  /** `onTaken` runs each time the stream took all that waited for it and asks for more. */
  whenTaken(onTaken: () => void): void {
    this.onTaken = onTaken
  }

  /** What its page hasn't taken goes: the stream ends at once, and so does the body it is. */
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
    return (
      this.streamBytes +
      encodedBytes(this.waitingBytes) +
      EVENT_FRAMING_BYTES * (this.waiting.length + this.passing.length)
    )
  }

  /** `LossyPath`: the page batches its receipts into POSTs, one in flight at a time, so the next leaves once the
   *  batch throttle ends and the POST before it came back. */
  ackGapMs(baseRtt: number): number {
    return Math.max(this.flushThrottleMs, baseRtt)
  }

  /** `LossyPath` */
  get transmittedBytes(): number {
    return this.pushedBytes
  }

  /** `LossyPath` */
  get reservedBytes(): number {
    const { current } = this
    return this.waitingBytes + (current === null ? 0 : current.frame.byteLength - current.offset)
  }

  /** `LossyPath`: the page acknowledges no byte of the stream but by its receipts. */
  get confirmedBytes(): number {
    return 0
  }

  /** `LossyPath`: the stream is in order, so an ask goes behind all that waits, as any data does. */
  ask(): void {
    const ask = encode.receiptReq()
    if (this.current === null && this.waiting.length === 0) return this.startEvent(ask)
    this.waiting.push(ask)
    this.waitingBytes += ask.byteLength
  }

  /** `LossyPath`: the stream is in order. */
  readonly asksAhead = false

  /** `LossyPath`: a window that drained before the page's batched receipt leaves the stream idle until it comes. */
  idlesBetweenBatches(drained: boolean): boolean {
    return drained
  }

  /** `LossyPath`: a value joins the stream as it is granted. */
  fitsNext(): boolean {
    return true
  }

  /** `LossyPath` */
  roomWanted(): void {}

  /** Whether a frame of channel `ix` is under way or waits: one of its lossy values sent now would pass it. */
  waitsIn(ix: number): boolean {
    const head = this.headStarted
    return (head !== null && readU16(head, 1) === ix) || this.passing.holds(ix) || this.waiting.holds(ix)
  }

  /** The encoded bytes a frame that goes at once is behind. */
  get streamBytes(): number {
    const { current } = this
    return this.stream.bufferedAmount + (current === null ? 0 : encodedBytes(current.frame.byteLength - current.offset))
  }

  /** A pair fits as one event when nothing on the stream or in either queue is ahead of it. */
  canGatherPublish(bytes: number): boolean {
    return (
      bytes <= WIRE_GATHER_BYTES &&
      this.takes &&
      this.current === null &&
      this.headStarted === null &&
      this.waiting.length === 0 &&
      this.passing.length === 0 &&
      this.stream.bufferedAmount === 0
    )
  }

  /** Gives an idle stream both frames of a publish in one event. */
  gatherPublish(index: number, seq: number, body: Uint8Array<ArrayBuffer>): void {
    const message = new Uint8Array(HEADER + body.byteLength)
    writeHeader(message, TAG.PUBLISH_TO, index, seq)
    message.set(body, HEADER)
    this.pushEvent(message, 0, message.byteLength)
  }

  /** Data waits for the stream to ask for it, as the frame the replay also holds: it's encoded a slice at a time. */
  send(frame: Uint8Array<ArrayBuffer>): void {
    const tag = frame[0]
    const atOnce =
      tag === undefined ||
      passesData(tag) ||
      (frame.byteLength <= WIRE_GATHER_BYTES && overtakes(frame, this.headStarted, this.waiting))
    if (atOnce && this.current !== null) {
      this.passing.push(frame)
      this.waitingBytes += frame.byteLength
      return
    }
    if (atOnce) {
      this.startEvent(frame)
      return
    }
    if (this.takes && this.current === null && this.waiting.length === 0) {
      this.startInOrder(frame)
      return
    }
    this.waiting.push(frame)
    this.waitingBytes += frame.byteLength
  }

  waitingPublishes(ix: number): number {
    return countWaitingPublishes(this.waiting, ix)
  }

  dropWaitingPublishes(ix: number, keep: number, upTo?: number): void {
    this.dropWaiting(droppingPublishes(ix, keep, upTo))
  }

  dropWaitingFrom(ix: number, from: 'publish' | 'start'): void {
    this.dropWaiting(droppingFrom(ix, from))
  }

  /** The stream is given an event as it starts: what passes and what waits, it has no byte of. */
  dropUngiven(ix: number): number {
    const cut = droppingLossy(ix)
    this.dropWaiting(cut.drops)
    return cut.count()
  }

  /** `drops` is asked in the order the stream takes the frames: what passes goes first. */
  private dropWaiting(drops: (frame: Uint8Array) => boolean): void {
    const goes = (frame: Uint8Array<ArrayBuffer>) => {
      if (!drops(frame)) return false
      this.waitingBytes -= frame.byteLength
      return true
    }
    this.passing.remove(goes)
    this.waiting.remove(goes)
  }

  /** What waits goes no more: past a wire only lost, the page's reconnect gets it from its channels' replay, and it could
   *  wait here for as long as the socket stays open taking nothing. An end the server decided goes as the `last` event,
   *  after the event under way, which nothing passes once it started: what waits ended with the wire, but for the
   *  channels' ends decided before it (`ERROR`), which go ahead of it in the order they were decided, so the page reads
   *  each channel's end as its server channel settled with it. What the stream then holds goes `letGoAfter` ms later,
   *  unless its page left before: a page that lives took it by then. */
  close(last: Uint8Array<ArrayBuffer> | null, letGoAfter: number): void {
    const { passing, waiting } = this
    this.passing = new ChannelFrames()
    this.waiting = new ChannelFrames()
    this.waitingBytes = 0
    if (last !== null) {
      while (this.current !== null) this.pushChunks()
      for (const queue of [passing, waiting]) {
        for (const frame of queue) {
          if (frame[0] === TAG.ERROR) this.pushEvent(frame, 0, frame.byteLength)
        }
      }
      this.stream.push(encodeSseEvent(last))
    }
    this.current = null
    this.carrier.close()
    this.stream.close()
    if (this.beforeLetGo !== null) this.beforeLetGo.timer = unrefTimer(setTimeout(() => this.letGo(), letGoAfter))
  }

  /** Hands the stream the data that waits, as far as it asks. */
  private handWaiting(): void {
    this.takes = true
    if (this.current !== null) this.pushChunks()
    while (this.takes) {
      const frame = this.waiting.shift()
      if (frame === undefined) {
        this.onTaken?.()
        // A lossy value can wait for its channel's frames to leave.
        return this.carrier.turn()
      }
      this.waitingBytes -= frame.byteLength
      this.startInOrder(frame)
    }
  }

  /** Starts the event of `frame`, next in the order data keeps. A head names its channel until its body's event ended. */
  private startInOrder(frame: Uint8Array<ArrayBuffer>): void {
    const isBody = this.headStarted !== null
    if (frame[0] === TAG.PUBLISH_TO) this.headStarted = frame
    this.startEvent(frame, isBody)
  }

  private startEvent(frame: Uint8Array<ArrayBuffer>, isBody = false): void {
    this.current = { frame, offset: 0, isBody }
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
      current.offset = Math.min(frame.byteLength, start + SSE_EVENT_SLICE_BYTES)
      this.pushEvent(frame, start, current.offset)
    } while (this.takes && current.offset < frame.byteLength)
    if (current.offset < frame.byteLength) return
    this.current = null
    if (current.isBody) this.headStarted = null
    for (let passing = this.passing.shift(); passing !== undefined; passing = this.passing.shift()) {
      this.waitingBytes -= passing.byteLength
      this.pushEvent(passing, 0, passing.byteLength)
    }
  }

  /** Gives the stream bytes `start` to `end` of `frame` as an event: every frame's bytes go to the stream here. */
  private pushEvent(frame: Uint8Array<ArrayBuffer>, start: number, end: number): void {
    if (frame[0] === TAG.RECEIPT) stampReceiptSent(frame, ms32(performance.now()))
    this.takes = this.stream.push(encodeSseEvent(frame, start, end))
    this.pushedBytes += end - start
    if (frame[0] === TAG.RECEIPT_REQ) this.carrier.askHanded(performance.now())
  }
}

/** What `bytes` of a frame take as base64url, unpadded. */
function encodedBytes(bytes: number): number {
  return Math.ceil((bytes * 4) / 3)
}

/** Frames in the order they go, counting each channel's: a body's index names no channel; its head does. */
class ChannelFrames extends Fifo<Uint8Array<ArrayBuffer>> {
  private framesOf = new Map<number, number>()

  /** Whether it holds a frame of channel `ix`. */
  holds(ix: number): boolean {
    return this.framesOf.has(ix)
  }

  override push(frame: Uint8Array<ArrayBuffer>): void {
    super.push(frame)
    this.count(frame, 1)
  }

  override shift(): Uint8Array<ArrayBuffer> | undefined {
    const frame = super.shift()
    if (frame !== undefined) this.count(frame, -1)
    return frame
  }

  override remove(drops: (frame: Uint8Array<ArrayBuffer>) => boolean): void {
    super.remove((frame) => {
      if (!drops(frame)) return false
      this.count(frame, -1)
      return true
    })
  }

  private count(frame: Uint8Array, by: 1 | -1): void {
    const tag = frame[0]
    if (tag === undefined || !isSequencedTag(tag) || isPublishBody(tag)) return
    const ix = readU16(frame, 1)
    const count = (this.framesOf.get(ix) ?? 0) + by
    if (count === 0) this.framesOf.delete(ix)
    else this.framesOf.set(ix, count)
  }
}

/** Whether data `frame` goes ahead of what its wire holds back, the publish head whose body is next and the frames that
 *  wait: a channel orders only its own frames, so a slow page's publishes don't hold up its other channels. Publishes
 *  keep their line, being what falls behind. Any other frame of the channel, one that ends or closes it too, waits behind
 *  all of it, so the page gets what was sent before. */
function overtakes(frame: Uint8Array, headStarted: Uint8Array | null, waiting: ChannelFrames): boolean {
  const tag = frame[0]
  if (tag === undefined || !isSequencedTag(tag) || tag === TAG.PUBLISH_TO || isPublishBody(tag)) return false
  const ix = readU16(frame, 1)
  if (headStarted !== null && readU16(headStarted, 1) === ix) return false
  return !waiting.holds(ix)
}
