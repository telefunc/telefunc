export { StreamSender }

import { assert } from '../../utils/assert.js'
import { CONTROL_LANE, WireMux } from '../flowControl/WireMux.js'
import { countsFrontier, type PathEstimate } from '../flowControl/PathEstimate.js'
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
  /** Whether the stream asks for more as the sender starts. */
  asking: boolean
  /** Runs each time the stream took all that waited and asks for more. */
  onTaken?: () => void
}

/** `sealing`: `last` goes once all that waits went (`seal`); `sealed`: it went, and nothing goes after it. */
type SealState =
  | { tag: 'open' }
  | { tag: 'sealing'; last: Uint8Array<ArrayBuffer>; onSealed: (() => void) | undefined }
  | { tag: 'sealed' }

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
  private readonly onTaken: (() => void) | undefined
  private asking: boolean
  /** The pass wrote units the stream hasn't taken yet. */
  private written = false
  private sealState: SealState = { tag: 'open' }

  constructor({ path, write, flush, unitBytes, frameBytes, pingInterval, asking, onTaken }: StreamSenderOptions) {
    this.path = path
    this.write = write
    this.flush = flush
    this.unitBytes = unitBytes
    this.pingInterval = pingInterval
    this.asking = asking
    this.onTaken = onTaken
    this.waiting = new WireMux({
      frameOf: (frame: Uint8Array<ArrayBuffer>) => frame,
      sizeOf: unitBytes,
      bytesIn: frameBytes,
    })
  }

  /** Sends `frame`: the wire's own as the stream asks, data as its lane, the stream and the path's room allow. A
   *  publish's head goes only with its body, which follows it at once. */
  send(frame: Uint8Array<ArrayBuffer>): void {
    assert(this.sealState.tag === 'open')
    const lane = this.waiting.routeFrame(frame)
    if (lane === CONTROL_LANE && this.asking) {
      this.hand(frame)
      return this.endPass()
    }
    this.waiting.push(frame, lane)
    if (lane !== CONTROL_LANE && frame[0] !== TAG.PUBLISH_TO) this.release()
  }

  /** Whether channel `ix`'s next data frame goes now, `ahead` bytes of data going before it: into its lane where that
   *  is empty, so that it takes its turn between the pieces of the other lanes' frames, else where the path has room. */
  takes(ix: number, ahead: number): boolean {
    return !this.waiting.lane(ix)?.length || this.path.room() - ahead - this.waiting.waitingBytes > 0
  }

  /** Whether channel `ix`'s next lossy value, a frame of `bytes`, goes now: nothing of the channel waits, and the path
   *  takes it (`PathEstimate.takesLossy`). */
  takesLossy(ix: number, bytes: number): boolean {
    return !this.waiting.lane(ix)?.length && this.path.takesLossy(this.unitBytes(bytes), performance.now())
  }

  /** A value waits outside it for the path's room: a mark goes now unless one is in flight, as only a receipt frees
   *  room. */
  waitsForRoom(): void {
    if (this.sealState.tag !== 'open') return
    const mark = this.path.takeDueMark(performance.now(), 'lossy')
    if (mark !== null) this.send(mark)
  }

  /** The stream asks for more. */
  asks(): void {
    this.asking = true
    this.release()
  }

  /** Hands the stream what waits, as far as it asks and the path's room allows: the wire's own frames, then a unit of
   *  each channel's lane in turn, a publish's body right behind its head. Once sealing, the room no longer counts, and
   *  the last frame goes once nothing else waits. */
  release(): void {
    if (!this.asking || this.sealState.tag === 'sealed') return
    const { path, waiting, sealState } = this
    const next = () => (this.asking ? waiting.shift(CONTROL_LANE) : undefined)
    for (let frame = next(); frame !== undefined; frame = next()) this.hand(frame)
    waiting.settle(CONTROL_LANE)
    if (!this.asking) return this.endPass()
    const { turn, whole } = path.sizes(this.pingInterval())
    // A sealed wire sends nothing after what waits: pacing it keeps nothing from waiting behind it.
    const room = sealState.tag === 'open' ? () => path.room() : () => Number.POSITIVE_INFINITY
    let blocked = false
    waiting.turns((lane) => {
      if (!this.asking) return 'held'
      const handing = waiting.take(lane, room, { turn, whole, pieces: true })
      if (handing === null) {
        blocked ||= waiting.lane(lane) !== undefined
        return 'passed'
      }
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
    if (sealState.tag === 'sealing') return this.endSealing(sealState)
    const mark = path.takeDueMark(performance.now(), blocked ? 'data' : null)
    if (mark !== null) this.send(mark)
    this.endPass()
    // Data that waits goes once the receipt the ask asks for frees room, or the stream asks for more.
    path.rests(waiting.size > 0)
    if (this.asking && waiting.size === 0) this.onTaken?.()
  }

  /** Sends all that waits, every lane in turn as the stream asks, then `last`, then runs `onSealed`: nothing is sent
   *  after it. */
  seal(last: Uint8Array<ArrayBuffer>, onSealed?: () => void): void {
    assert(this.sealState.tag === 'open')
    this.sealState = { tag: 'sealing', last, onSealed }
    this.release()
  }

  /** The pass of a sealing sender ends with its last frame where the stream still asks. */
  private endSealing({ last, onSealed }: Extract<SealState, { tag: 'sealing' }>): void {
    if (!this.asking) return this.endPass()
    // With no room to wait for, a pass the stream asks through hands all that waits.
    assert(this.waiting.size === 0)
    this.hand(last)
    this.endPass()
    this.sealState = { tag: 'sealed' }
    onSealed?.()
  }

  /** The stream takes what the pass wrote. */
  private endPass(): void {
    if (!this.written) return
    this.written = false
    this.asking = this.flush()
  }

  /** Writes `frame`, and a PIECE descriptor's `slice`, counted where the receiver counts it. */
  private hand(frame: Uint8Array<ArrayBuffer>, slice?: Uint8Array<ArrayBuffer>): void {
    if (countsFrontier(frame)) this.path.handed(this.unitBytes(frame.byteLength + (slice?.byteLength ?? 0)))
    this.written = true
    this.asking = this.write(frame, slice)
  }
}
