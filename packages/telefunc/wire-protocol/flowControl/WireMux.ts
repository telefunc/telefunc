export { WireMux, CONTROL_LANE, lossyOf }
export type { BufferedWireQueue, Handing, Turn, WireQueue, WireQueueOwner }

import { Fifo } from '../../utils/Fifo.js'
import { assert } from '../../utils/assert.js'
import { WIRE_PIECE_MIN_BYTES } from '../constants.js'
import type { Receipt } from '../wire/frame.js'
import type { PathEstimate } from './PathEstimate.js'
import { SEQ_OFFSET, SEQ_SPAN, readU16, readU32 } from '../wire/header.js'
import { TAG, isPublishBody, isSequencedTag } from '../wire/tags.js'
import { PIECE_HEADER_BYTES, sliceBytes } from '../wire/fragments.js'

/** The lane of what isn't a channel's: the wire's control frames. */
const CONTROL_LANE = -2

/** What a server wire holds back for its page, which a broadcast falling behind, or a channel its page left, can let go of. */
interface WireQueue {
  /** How many of channel `ix`'s publishes wait here, counted by their heads: its newest ones. */
  waitingPublishes(ix: number): number
  /** Drops channel `ix`'s publishes at `seqs` that wait here, each head with its body. */
  dropWaitingPublishes(ix: number, seqs: readonly number[]): void
  /** Drops what of channel `ix` waits here, receipts too: from its oldest publish on, or from the start. */
  dropWaitingFrom(ix: number, from: 'publish' | 'start'): void
  /** For an aborted channel: drops channel `ix`'s lossy sends and publishes of which the socket has been given no byte,
   *  frames gathered for it included. A body whose head the socket has stays. Returns how many went. */
  dropUngiven(ix: number): number
}

/** A wire queue that tracks the bytes copied by the transport. */
interface BufferedWireQueue extends WireQueue {
  /** What its sender knows of the path its events take. */
  readonly path: PathEstimate
  /** Takes the page's RECEIPT, which arrived at `at`: what it read frees room. */
  receipt(receipt: Receipt, at: number): void
  /** Whether channel `ix`'s frames wait here. */
  dataWaits(ix: number): boolean
  readonly copiedBytes: number
  /** When the transport last took what it sends, or opened. */
  readonly lastSentAt: number
  /** Binds the wire's sender, once, before the transport can take anything. */
  bind(owner: WireQueueOwner): void
  /** What this task handed goes as it ends. */
  endTask(): void
  whenLetGo(onLetGo: () => void): void
  /** A value waits outside it for the path's room: a mark goes now unless one is in flight, as only a receipt frees
   *  room. */
  waitsForRoom(): void
  /** Sends `last` behind all that waits, as the transport takes it but without the path's room: nothing goes after it. */
  seal(last: Uint8Array<ArrayBuffer>): void
}

/** What a buffered wire queue calls back on the wire's sender. */
type WireQueueOwner = {
  /** Runs each time the transport took all that waited for it and asks for more. */
  onTaken: () => void
  /** What each message it forms carries then: the RECEIPT this side owes. */
  rider: () => Uint8Array<ArrayBuffer> | null
  /** Has its `endTask` run as the task ends: the wire's `TaskEnd`. */
  touchTaskEnd: () => void
}

/** What a lane did with its turn: handed a unit, had none it may hand now, or keeps the turn till it may. */
type Turn = 'went' | 'passed' | 'held'

/** What a lane's head hands now: whole, with the body that follows a PUBLISH_TO, or a piece of `n` bytes from `at` of
 *  its `unit`, the body where it has one. */
type Handing<Unit> =
  | { whole: true; head: Unit; body: Unit | undefined }
  | { whole: false; head: Unit; body: Unit | undefined; unit: Uint8Array<ArrayBuffer>; at: number; n: number }

type WireMuxOptions<Unit> = {
  frameOf: (unit: Unit) => Uint8Array<ArrayBuffer>
  /** What a frame of `bytes` takes on its carrier, which the room, a turn and the largest whole frame count in. */
  sizeOf?: (bytes: number) => number
  /** The most bytes of a frame that take `size` on its carrier: `sizeOf`'s inverse. */
  bytesIn?: (size: number) => number
}

/** What one direction of a wire holds back till its turn: a lane per channel, the lanes taking turns, so that no
 *  channel's backlog holds up another's. A publish's body names no channel: it waits in its head's lane, right behind
 *  it, so the two go as one. */
class WireMux<Unit = Uint8Array<ArrayBuffer>> {
  /** In turn order: a lane that had its turn goes behind the others. */
  private lanes = new Map<number, Fifo<Unit>>()
  /** The lane of the newest publish head, where its body follows it. */
  private bodyLane = 0
  /** Each lane's head under way: how many of its unit's bytes went in pieces. */
  private readonly cuts = new Map<number, number>()
  private readonly frameOf: (unit: Unit) => Uint8Array<ArrayBuffer>
  private readonly sizeOf: (bytes: number) => number
  private readonly bytesIn: (size: number) => number
  /** What waits, as `sizeOf` counts it. */
  bytes = 0

  constructor({ frameOf, sizeOf = (bytes) => bytes, bytesIn = (size) => size }: WireMuxOptions<Unit>) {
    this.frameOf = frameOf
    this.sizeOf = sizeOf
    this.bytesIn = bytesIn
  }

  /** What waits, as `sizeOf` counts it, less what of the heads under way went. */
  get waitingBytes(): number {
    let went = 0
    for (const [lane, cut] of this.cuts) {
      const { byteLength } = this.cutUnit(lane)
      went += this.sizeOf(byteLength) - this.sizeOf(byteLength - cut)
    }
    return this.bytes - went
  }

  /** The frame lane `lane`'s head cuts: a PUBLISH_TO's body, else the head itself. */
  private cutUnit(lane: number): Uint8Array<ArrayBuffer> {
    const units = this.lanes.get(lane)
    const head = units?.peek()
    assert(units !== undefined && head !== undefined)
    const headFrame = this.frameOf(head)
    const body = headFrame[0] === TAG.PUBLISH_TO ? units.at(1) : undefined
    return body === undefined ? headFrame : this.frameOf(body)
  }

  /** What lane `lane`'s head hands now: whole where it fits `room` (what it may have, its `unit` the body where it has
   *  one), `turn` while another lane waits, and `whole`, all as `sizeOf` counts; else, with `pieces`, a piece that
   *  fits, a turn and `whole` allowing at least the smallest. Null where it has none it may hand. A head that went
   *  whole, or whose last piece went, is off the lane. */
  take(
    lane: number,
    room: (unit: Uint8Array<ArrayBuffer>) => number,
    { turn, whole, pieces }: { turn: number; whole: number; pieces: boolean },
  ): Handing<Unit> | null {
    const units = this.lanes.get(lane)
    const head = units?.peek()
    if (units === undefined || head === undefined) return null
    const headFrame = this.frameOf(head)
    const body = headFrame[0] === TAG.PUBLISH_TO ? units.at(1) : undefined
    // A PUBLISH_TO waits for the body that follows it.
    if (headFrame[0] === TAG.PUBLISH_TO && body === undefined) return null
    const unit = this.frameOf(body ?? head)
    const cut = this.cuts.get(lane) ?? 0
    const share = this.lanes.size > 1 ? turn : Number.POSITIVE_INFINITY
    const fits = Math.min(room(unit), share, whole)
    const size = this.sizeOf(unit.byteLength) + (body === undefined ? 0 : this.sizeOf(headFrame.byteLength))
    if (cut === 0 && size <= fits) {
      this.shift(lane)
      if (body !== undefined) this.shift(lane)
      return { whole: true, head, body }
    }
    // A piece carries its descriptor ahead of the slice, in the same room; a turn at its floor takes the smallest.
    const minPiece = this.sizeOf(WIRE_PIECE_MIN_BYTES + PIECE_HEADER_BYTES)
    const pieceFits = Math.min(room(unit), Math.max(share, minPiece), Math.max(whole, minPiece))
    const n = pieces ? sliceBytes(unit.byteLength - cut, this.bytesIn(pieceFits) - PIECE_HEADER_BYTES) : 0
    if (n === 0) return null
    if (cut + n < unit.byteLength) this.cuts.set(lane, cut + n)
    else {
      this.cuts.delete(lane)
      this.shift(lane)
      if (body !== undefined) this.shift(lane)
    }
    return { whole: false, head, body, unit, at: cut, n }
  }

  /** How many units at lane `lane`'s head are under way: a head some pieces of went, and its body. */
  underWay(lane: number): number {
    if (!this.cuts.has(lane)) return 0
    // A cut lives while its lane's head is partway out: `take` deletes it before shifting that head.
    const head = this.lanes.get(lane)?.peek()
    assert(head !== undefined)
    return this.frameOf(head)[0] === TAG.PUBLISH_TO ? 2 : 1
  }

  /** How many lanes have units waiting. */
  get size(): number {
    return this.lanes.size
  }

  /** The lane `frame` waits in: its channel's, a publish body its head's, the wire's own frames apart. A PUBLISH_TO
   *  routes the body after it. */
  routeFrame(frame: Uint8Array<ArrayBuffer>): number {
    const tag = frame[0]
    if (isPublishBody(tag)) return this.bodyLane
    if (!isSequencedTag(tag)) return CONTROL_LANE
    const ix = readU16(frame, 1)
    if (tag === TAG.PUBLISH_TO) this.bodyLane = ix
    return ix
  }

  push(unit: Unit, lane = this.routeFrame(this.frameOf(unit))): void {
    let units = this.lanes.get(lane)
    if (units === undefined) this.lanes.set(lane, (units = new Fifo()))
    units.push(unit)
    this.bytes += this.sizeOf(this.frameOf(unit).byteLength)
  }

  /** Lane `lane`'s units, oldest first; undefined while none wait. */
  lane(lane: number): Fifo<Unit> | undefined {
    return this.lanes.get(lane)
  }

  /** Whether units wait in lane `lane`. */
  hasWaiting(lane: number): boolean {
    return (this.lane(lane)?.length ?? 0) > 0
  }

  /** Takes the oldest unit off `lane`, which keeps its place in turn order till `turns` or `settle` looks at it. */
  shift(lane: number): Unit | undefined {
    const unit = this.lanes.get(lane)?.shift()
    if (unit !== undefined) this.bytes -= this.sizeOf(this.frameOf(unit).byteLength)
    return unit
  }

  /** Drops `lane` from turn order once it has no unit left. */
  settle(lane: number): void {
    if (this.lanes.get(lane)?.length === 0) this.lanes.delete(lane)
  }

  /** Gives the lanes their turns, each in turn order: `serve` hands what lane `lane` may. A lane that went or passed goes
   *  behind the others, or leaves with no unit left. `held` ends the round, as does a whole round with nothing handed.
   *  A lane dropped meanwhile, or a mux emptied, by what a turn handed, takes no more turns. */
  turns(serve: (lane: number, units: Fifo<Unit>) => Turn): void {
    const { lanes } = this
    let idle = 0
    for (const [key, units] of lanes) {
      const turn = serve(key, units)
      if (this.lanes !== lanes) return
      if (turn === 'held') return
      if (lanes.get(key) !== units) continue
      lanes.delete(key)
      if (units.length > 0) lanes.set(key, units)
      idle = turn === 'went' ? 0 : idle + 1
      if (idle >= lanes.size) return
    }
  }

  /** Every unit, lane by lane in turn order. */
  *[Symbol.iterator](): Generator<Unit> {
    for (const units of this.lanes.values()) yield* units
  }

  /** Removes the units `drops` says go, asked on each lane by lane in turn order, but those under way (`underWay`). */
  remove(drops: (frame: Uint8Array<ArrayBuffer>) => boolean): void {
    for (const key of [...this.lanes.keys()]) this.removeIn(key, drops)
  }

  /** Empties the mux, and returns what waited, lane by lane in turn order. */
  clear(): Unit[] {
    const units = [...this]
    this.lanes = new Map()
    this.cuts.clear()
    this.bytes = 0
    return units
  }

  /** How many of channel `ix`'s publishes wait, counted by their heads: its newest ones, but one under way. */
  publishesOf(ix: number): number {
    const underWay = this.underWay(ix)
    let count = 0
    let at = 0
    for (const unit of this.lanes.get(ix) ?? [])
      if (at++ >= underWay && this.frameOf(unit)[0] === TAG.PUBLISH_TO) count++
    return count
  }

  /** Drops channel `ix`'s publishes at `seqs` that wait, each head with its body. A head
   *  carries its seq's low 32 bits, which no two publishes a lane holds share. */
  dropPublishes(ix: number, seqs: readonly number[]): void {
    const dropping = new Set(seqs.map((seq) => seq % SEQ_SPAN))
    let bodyNext = false
    this.removeIn(ix, (frame) => {
      if (bodyNext) {
        bodyNext = false
        return true
      }
      if (frame[0] !== TAG.PUBLISH_TO) return false
      return (bodyNext = dropping.has(readU32(frame, SEQ_OFFSET)))
    })
  }

  /** Drops what of channel `ix` waits, receipts too: from its oldest publish on, or from the start. */
  dropFrom(ix: number, from: 'publish' | 'start'): void {
    let dropping = from === 'start'
    let bodyNext = false
    this.removeIn(ix, (frame) => {
      if (bodyNext) {
        bodyNext = false
        return true
      }
      const tag = frame[0]
      if (tag === TAG.PUBLISH_TO) dropping = bodyNext = true
      // A body whose head left stays: it goes in the order it was sent.
      return dropping && isSequencedTag(tag) && !isPublishBody(tag)
    })
  }

  /** Asks `drops` of `lane`'s units in order, but those under way, which stay: the peer has some of their bytes. */
  private removeIn(lane: number, drops: (frame: Uint8Array<ArrayBuffer>) => boolean): void {
    const units = this.lanes.get(lane)
    if (units === undefined) return
    const underWay = this.underWay(lane)
    let at = 0
    units.remove((unit) => {
      if (at++ < underWay || !drops(this.frameOf(unit))) return false
      this.bytes -= this.sizeOf(this.frameOf(unit).byteLength)
      return true
    })
    this.settle(lane)
  }
}

/** Tells, in the order frames go, whether each is one of channel `ix`'s lossy sends or publishes, a head and the frame
 *  after it; `count` then says how many went. */
function lossyOf(ix: number): { drops: (frame: Uint8Array) => boolean; count: () => number } {
  let count = 0
  let bodyNext = false
  const drops = (frame: Uint8Array): boolean => {
    if (bodyNext) {
      bodyNext = false
      return true
    }
    if (frame[0] !== TAG.PUBLISH_TO || readU16(frame, 1) !== ix) return false
    count++
    return (bodyNext = true)
  }
  return { drops, count: () => count }
}
