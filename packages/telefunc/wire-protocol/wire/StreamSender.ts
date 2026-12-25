export { StreamSender }

import { assert } from '../../utils/assert.js'
import { CONTROL_LANE, WireMux } from '../flowControl/WireMux.js'
import type { PathEstimate } from '../flowControl/PathEstimate.js'
import { countsFrontier } from './carrierBytes.js'
import { encode } from './frame.js'
import { pieceRoute } from './fragments.js'
import { readU16, readU32, SEQ_OFFSET } from './header.js'
import { TAG } from './tags.js'

type StreamSenderOptions = {
  path: PathEstimate
  /** Adds `frame` as one unit to what the pass writes, a PIECE descriptor's `slice` right behind it: whether the pass
   *  may write more. A unit the stream takes in part goes on as it asks, before any other. */
  write: (frame: Uint8Array<ArrayBuffer>, slice?: Uint8Array<ArrayBuffer>) => boolean
  /** Hands the stream what the pass wrote, as far as it asks: whether it asks for more. */
  flush: () => boolean
  /** The bytes a frame of `bytes` takes on the stream. */
  unitBytes: (bytes: number) => number
  /** The most bytes of a frame that take `size` on the stream: `unitBytes`' inverse. */
  frameBytes: (size: number) => number
  /** The wire's ping interval now, which sizes its pieces and the frames that go whole (`PathEstimate.sizes`). */
  pingInterval: () => number
  /** The RECEIPT this side owes, built as a pass ends so that it rides the chunk; null where
   *  none is owed. */
  rider: () => Uint8Array<ArrayBuffer> | null
  /** Whether the stream asks for more as the sender starts. */
  asking: boolean
  /** Runs each time an ask or receipt drains all that waited and the stream asks for more. */
  onTaken: () => void
  /** Has `endTask` run as this task ends: the wire's `TaskEnd`. */
  touchTaskEnd: () => void
}

/** `sealing`: `last` goes once all that waits went (`seal`); `closed`: it went, or the stream
 *  ended (`close`), and nothing goes after it: a send, an ask or a task end queued before
 *  writes nothing to it. */
type SendState =
  | { tag: 'open' }
  | { tag: 'sealing'; last: Uint8Array<ArrayBuffer>; onSealed: (() => void) | undefined }
  | { tag: 'closed' }

/** Sends one direction of a wire over an HTTP stream, which asks for more as it reads: an SSE event stream down, a
 *  streaming upload up. Data waits for the stream to ask and for the path's room, each channel in its lane, the lanes
 *  taking turns a unit at a time; a frame that doesn't fit the room, the largest that goes whole or, while another lane
 *  waits, a turn goes in PIECEs. The wire's own frames go as the stream asks, ahead of the data. What one pass writes,
 *  `flush` hands the stream, in chunks of its writer's making. */
class StreamSender {
  readonly path: PathEstimate
  /** What waits, by the bytes it takes on the stream. */
  readonly waiting: WireMux
  private readonly write: StreamSenderOptions['write']
  private readonly flush: () => boolean
  private readonly unitBytes: (bytes: number) => number
  private readonly pingInterval: () => number
  private readonly rider: () => Uint8Array<ArrayBuffer> | null
  private readonly onTaken: () => void
  private readonly touchTaskEnd: () => void
  private asking: boolean
  /** The pass wrote units the stream hasn't taken yet. */
  private written = false
  private state: SendState = { tag: 'open' }

  constructor({
    path,
    write,
    flush,
    unitBytes,
    frameBytes,
    pingInterval,
    rider,
    asking,
    onTaken,
    touchTaskEnd,
  }: StreamSenderOptions) {
    this.path = path
    this.write = write
    this.flush = flush
    this.unitBytes = unitBytes
    this.pingInterval = pingInterval
    this.rider = rider
    this.asking = asking
    this.onTaken = onTaken
    this.touchTaskEnd = touchTaskEnd
    this.waiting = new WireMux({
      frameOf: (frame: Uint8Array<ArrayBuffer>) => frame,
      sizeOf: unitBytes,
      bytesIn: frameBytes,
    })
  }

  /** Sends `frame`: the wire's own as the stream asks, in the chunk of this task's frames, data
   *  as its lane, the stream and the path's room allow. A publish's head goes only with its
   *  body, which follows it at once. */
  send(frame: Uint8Array<ArrayBuffer>): void {
    if (this.state.tag === 'closed') return
    assert(this.state.tag === 'open')
    const lane = this.waiting.routeFrame(frame)
    if (lane === CONTROL_LANE && this.asking) {
      this.hand(frame)
      return this.touchTaskEnd()
    }
    this.waiting.push(frame, lane)
    if (lane !== CONTROL_LANE && frame[0] !== TAG.PUBLISH_TO) this.drain()
  }

  /** Whether channel `ix`'s next data frame goes now, `ahead` bytes of data going before it: into its lane where that
   *  is empty, so that it takes its turn between the pieces of the other lanes' frames, else where the path has room. */
  takes(ix: number, ahead: number): boolean {
    return !this.waiting.hasWaiting(ix) || this.path.room() - ahead - this.waiting.waitingBytes > 0
  }

  /** Whether channel `ix`'s next lossy value, a frame of `bytes`, goes now: nothing of the channel waits, and the path
   *  takes it (`PathEstimate.takesLossy`). */
  takesLossy(ix: number, bytes: number): boolean {
    if (this.waiting.hasWaiting(ix)) return false
    return this.path.takesLossy(this.unitBytes(bytes), performance.now())
  }

  /** A value waits outside it for the path's room: a mark goes now unless one is in flight, as only a receipt frees
   *  room. */
  waitsForRoom(): void {
    if (this.state.tag !== 'open') return
    const mark = this.path.takeDueMark(performance.now(), 'lossy')
    if (mark !== null) this.send(mark)
  }

  /** The stream asks for more. */
  asks(): void {
    if (this.state.tag === 'closed') return
    this.asking = true
    this.release()
  }

  /** Hands the stream what waits, as far as it asks and the path's room allows, then tells
   *  `onTaken` when an open stream took all that waited and still asks for more. */
  release(): void {
    this.drain()
    if (this.state.tag === 'open' && this.asking && this.waiting.size === 0) this.onTaken()
  }

  /** Hands the stream what waits, as far as it asks and the path's room allows: the wire's own frames, then a unit of
   *  each channel's lane in turn, a publish's body right behind its head. Once sealing, the room no longer counts, and
   *  the last frame goes once nothing else waits. */
  private drain(): void {
    if (this.state.tag === 'closed' || !this.asking) return
    const { path, waiting, state } = this
    const next = () => (this.asking ? waiting.shift(CONTROL_LANE) : undefined)
    for (let frame = next(); frame !== undefined; frame = next()) this.hand(frame)
    waiting.settle(CONTROL_LANE)
    if (!this.asking) return this.endTask()
    const { turn, whole } = path.sizes(this.pingInterval())
    // A sealed wire sends nothing after what waits: pacing it keeps nothing from waiting behind it.
    let room: () => number
    if (state.tag === 'open') room = () => path.room()
    else room = () => Number.POSITIVE_INFINITY
    let blocked = false
    let went = false
    waiting.turns((lane) => {
      if (!this.asking) return 'held'
      const handing = waiting.take(lane, room, { turn, whole, pieces: true })
      if (handing === null) {
        blocked ||= waiting.lane(lane) !== undefined
        return 'passed'
      }
      went = true
      const { head, body } = handing
      if (handing.whole) {
        this.hand(head)
        if (body !== undefined) this.hand(body)
        return 'went'
      }
      const route = pieceRoute(handing.unit, body ? { index: readU16(head, 1), seq: readU32(head, SEQ_OFFSET) } : null)
      const slice = handing.unit.subarray(handing.at, handing.at + handing.n)
      this.hand(encode.piece(route.route, route.routeSeq, route.kind, handing.unit.byteLength), slice)
      return 'went'
    })
    if (state.tag === 'sealing') return this.endSealing(state)
    // A demand held behind the data that went may go now (`Demands`).
    if (went) this.touchTaskEnd()
    const mark = path.takeDueMark(performance.now(), blocked ? 'data' : null)
    if (mark !== null) this.send(mark)
    this.endTask()
    // Data that waits goes once the receipt the ask asks for frees room, or the stream asks for more.
    path.rests(waiting.size > 0)
  }

  /** Sends all that waits, every lane in turn as the stream asks, then the RECEIPT owed and
   *  `last`, then runs `onSealed`: nothing is sent after it. */
  seal(last: Uint8Array<ArrayBuffer>, onSealed?: () => void): void {
    assert(this.state.tag === 'open')
    this.state = { tag: 'sealing', last, onSealed }
    this.drain()
  }

  /** The pass of a sealing sender ends with its last frame where the stream still asks. */
  private endSealing({ last, onSealed }: Extract<SendState, { tag: 'sealing' }>): void {
    if (!this.asking) return this.endTask()
    // With no room to wait for, a pass the stream asks through hands all that waits.
    assert(this.waiting.size === 0)
    const rider = this.rider()
    if (rider !== null) this.hand(rider)
    this.hand(last)
    this.written = false
    this.flush()
    this.close()
    onSealed?.()
  }

  /** The stream ends: nothing goes to it anymore. Returns what waited. */
  close(): Uint8Array<ArrayBuffer>[] {
    this.state = { tag: 'closed' }
    this.written = false
    this.asking = false
    return this.waiting.clear()
  }

  /** The stream takes what was written, the RECEIPT owed riding it: as the task ends, and as a
   *  pass over what waits ends. */
  endTask(): void {
    if (this.state.tag === 'closed' || !this.written) return
    const rider = this.rider()
    if (rider !== null) this.hand(rider)
    this.written = false
    this.asking = this.flush()
    if (this.waiting.size === 0) this.path.rests(false)
  }

  /** Writes `frame`, and a PIECE descriptor's `slice`, counted where the receiver counts it. */
  private hand(frame: Uint8Array<ArrayBuffer>, slice?: Uint8Array<ArrayBuffer>): void {
    if (countsFrontier(frame)) this.path.handed(this.unitBytes(frame.byteLength + (slice?.byteLength ?? 0)))
    this.written = true
    this.asking = this.write(frame, slice)
  }
}
