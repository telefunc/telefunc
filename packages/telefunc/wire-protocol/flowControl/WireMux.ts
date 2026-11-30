export { WireMux, CONTROL_LANE, FIN_LANE, lossyOf }
export type { BufferedWireQueue, Front, Turn, WireQueue }

import { Fifo } from '../../utils/Fifo.js'
import { readU16 } from '../wire/header.js'
import { TAG, isPublishBody, isSequencedTag } from '../wire/tags.js'

/** The lanes of what isn't a channel's: the wire's control frames, and the frame that ends a wire's data, which goes
 *  once nothing else waits. */
const CONTROL_LANE = -2
const FIN_LANE = -1

/** What a server wire holds back for its page, which a broadcast falling behind, or a channel its page left, can let go of. */
interface WireQueue {
  /** How many of channel `ix`'s publishes wait here, counted by their heads: its newest ones. */
  waitingPublishes(ix: number): number
  /** Drops channel `ix`'s publishes that wait here, but its oldest `keep`; with `upTo`, only those among its oldest
   *  `upTo`. */
  dropWaitingPublishes(ix: number, keep: number, upTo?: number): void
  /** Drops what of channel `ix` waits here, receipts too: from its oldest publish on, or from the start. */
  dropWaitingFrom(ix: number, from: 'publish' | 'start'): void
  /** For an aborted channel: drops channel `ix`'s lossy sends and publishes of which the socket has been given no byte,
   *  frames gathered for it included. A body whose head the socket has stays. Returns how many went. */
  dropUngiven(ix: number): number
}

/** A wire queue that tracks the bytes copied by the transport. */
interface BufferedWireQueue extends WireQueue {
  readonly copiedBytes: number
  /** `onTaken` runs each time the transport took all that waited for it and asks for more. */
  whenTaken(onTaken: () => void): void
  whenLetGo(onLetGo: () => void): void
}

/** A lane's unit under way that the socket has no byte of yet, which waits ahead of the lane: `drop` lets go of it. */
type Front<Unit> = { unit: Unit; drop: () => void }

/** What a lane did with its turn: handed a unit, had none it may hand now, or keeps the turn till it may. */
type Turn = 'went' | 'passed' | 'held'

type WireMuxOptions<Unit> = {
  frameOf: (unit: Unit) => Uint8Array<ArrayBuffer>
  /** The bytes a waiting unit counts for in `bytes`. */
  sizeOf?: (frame: Uint8Array<ArrayBuffer>) => number
}

/** What one direction of a wire holds back till its turn: a lane per channel, the lanes taking turns, so that no
 *  channel's backlog holds up another's. A publish's body names no channel: it waits in its head's lane, right behind
 *  it, so the two go as one. */
class WireMux<Unit = Uint8Array<ArrayBuffer>> {
  /** In turn order: a lane that had its turn goes behind the others. */
  private lanes = new Map<number, Fifo<Unit>>()
  /** The lane of the newest publish head, where its body follows it. */
  private bodyLane = 0
  private readonly frameOf: (unit: Unit) => Uint8Array<ArrayBuffer>
  private readonly sizeOf: (frame: Uint8Array<ArrayBuffer>) => number
  /** What waits, as `sizeOf` counts it. */
  bytes = 0

  constructor({ frameOf, sizeOf = (frame) => frame.byteLength }: WireMuxOptions<Unit>) {
    this.frameOf = frameOf
    this.sizeOf = sizeOf
  }

  /** How many lanes have units waiting, or keep their turn (`turns`). */
  get size(): number {
    return this.lanes.size
  }

  /** The lane `frame` waits in: its channel's, a publish body its head's, the wire's own frames apart. */
  laneOf(frame: Uint8Array<ArrayBuffer>): number {
    const tag = frame[0]
    if (isPublishBody(tag)) return this.bodyLane
    if (!isSequencedTag(tag)) return tag === TAG.FIN ? FIN_LANE : CONTROL_LANE
    const ix = readU16(frame, 1)
    if (tag === TAG.PUBLISH_TO) this.bodyLane = ix
    return ix
  }

  push(unit: Unit, lane = this.laneOf(this.frameOf(unit))): void {
    let units = this.lanes.get(lane)
    if (units === undefined) this.lanes.set(lane, (units = new Fifo()))
    units.push(unit)
    this.bytes += this.sizeOf(this.frameOf(unit))
  }

  /** Lane `lane`'s units, oldest first; undefined while none wait. */
  lane(lane: number): Fifo<Unit> | undefined {
    return this.lanes.get(lane)
  }

  /** Takes the oldest unit off `lane`, which keeps its place in turn order till `turns` or `settle` looks at it. */
  shift(lane: number): Unit | undefined {
    const unit = this.lanes.get(lane)?.shift()
    if (unit !== undefined) this.bytes -= this.sizeOf(this.frameOf(unit))
    return unit
  }

  /** Makes sure `lane` waits for its turn, with or without units: a lane whose unit is under way keeps its turn. */
  hold(lane: number): void {
    if (!this.lanes.has(lane)) this.lanes.set(lane, new Fifo())
  }

  /** Drops `lane` from turn order once it has no unit left, unless `keeps`. */
  settle(lane: number, keeps = false): void {
    if (!keeps && this.lanes.get(lane)?.length === 0) this.lanes.delete(lane)
  }

  /** Gives the lanes their turns, each in turn order: `serve` hands what lane `lane` may. A lane that went or passed goes
   *  behind the others; one that `keeps` stays with no unit left. `held` ends the round, as does a whole round with
   *  nothing handed. FIN's lane passes while any other waits. A lane dropped meanwhile, or a mux emptied, by what a
   *  turn handed, takes no more turns. */
  turns(serve: (lane: number, units: Fifo<Unit>) => Turn, keeps: (lane: number) => boolean = () => false): void {
    const { lanes } = this
    let idle = 0
    for (const [key, units] of lanes) {
      const turn = key === FIN_LANE && lanes.size > 1 ? 'passed' : serve(key, units)
      if (this.lanes !== lanes) return
      if (turn === 'held') return
      if (lanes.get(key) !== units) continue
      lanes.delete(key)
      if (units.length > 0 || keeps(key)) lanes.set(key, units)
      idle = turn === 'went' ? 0 : idle + 1
      if (idle >= lanes.size) return
    }
  }

  /** Every unit, lane by lane in turn order. */
  *[Symbol.iterator](): Generator<Unit> {
    for (const units of this.lanes.values()) yield* units
  }

  /** Removes the units `drops` says go, asked on each lane by lane in turn order, a lane's `frontOf` first. */
  remove(
    drops: (frame: Uint8Array<ArrayBuffer>) => boolean,
    frontOf: (lane: number) => Front<Unit> | undefined = () => undefined,
  ): void {
    for (const key of [...this.lanes.keys()]) this.removeIn(key, frontOf(key), drops)
  }

  /** Empties the mux, and returns what waited, lane by lane in turn order. */
  clear(): Unit[] {
    const units = [...this]
    this.lanes = new Map()
    this.bytes = 0
    return units
  }

  /** How many of channel `ix`'s publishes wait, counted by their heads: its newest ones. */
  publishesOf(ix: number, front?: Front<Unit>): number {
    let count = front !== undefined && this.frameOf(front.unit)[0] === TAG.PUBLISH_TO ? 1 : 0
    for (const unit of this.lanes.get(ix) ?? []) if (this.frameOf(unit)[0] === TAG.PUBLISH_TO) count++
    return count
  }

  /** Drops channel `ix`'s publishes that wait, but its oldest `keep`; with `upTo`, only those among its oldest `upTo`. */
  dropPublishes(ix: number, keep: number, upTo = Number.POSITIVE_INFINITY, front?: Front<Unit>): void {
    let heads = 0
    let bodyNext = false
    this.removeIn(ix, front, (frame) => {
      if (bodyNext) {
        bodyNext = false
        return true
      }
      if (frame[0] !== TAG.PUBLISH_TO) return false
      bodyNext = heads >= keep && heads < upTo
      heads++
      return bodyNext
    })
  }

  /** Drops what of channel `ix` waits, receipts too: from its oldest publish on, or from the start. */
  dropFrom(ix: number, from: 'publish' | 'start', front?: Front<Unit>): void {
    let dropping = from === 'start'
    let bodyNext = false
    this.removeIn(ix, front, (frame) => {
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

  /** Asks `drops` of `front`, then of `lane`'s units in order. */
  private removeIn(
    lane: number,
    front: Front<Unit> | undefined,
    drops: (frame: Uint8Array<ArrayBuffer>) => boolean,
  ): void {
    if (front !== undefined && drops(this.frameOf(front.unit))) front.drop()
    const units = this.lanes.get(lane)
    if (units === undefined) return
    units.remove((unit) => {
      if (!drops(this.frameOf(unit))) return false
      this.bytes -= this.sizeOf(this.frameOf(unit))
      return true
    })
    this.settle(lane, front !== undefined)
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
