export { LaneHistory }
export type { LaneFrame, LaneRoute }

import type { OrderingInfo } from 'telefunc/__internal'
import { unrefTimer } from 'telefunc/__internal'
import { assert } from './assert.js'
import { NO_ID, type LaneStart } from './orderRecord.js'

/** A frame as its route decoded it: its lane key on the route's channel (`''` on a
 *  channel of one lane), its place, its commit's id and the one before it on its lane
 *  (`NO_ID` for none), and the commit's fence token, if armed. `passedBefore`: once its
 *  route reads where its key stands for it, the highest place the route had brought the
 *  lane before it, so the frame offered again is of what that read saw; else null. */
type LaneFrame = {
  lane: string
  place: number
  id: bigint
  prev: bigint
  payload: Uint8Array
  info: OrderingInfo
  token: string | null
  via: LaneRoute
  passedBefore: number | null
}

/** One subscription on a channel that carries the lane: it delivers what the
 *  lane decides to deliver, and reports. */
type LaneRoute = {
  /** The history its last ready start came from: null before its first. */
  readonly history: string | null
  /** `rewound`: the lane follows a frame at or below the last place it delivered. */
  deliver(frame: LaneFrame, rewound: boolean): void
  /** The frame isn't delivered: its fence settles. */
  dropped(frame: LaneFrame): void
  /** The lane can't place `frame` on what it delivered, or a frame before it never came: the
   *  route reads where its key stands and what it missed, as after a cut, and offers the
   *  frame again after that read. */
  forked(frame: LaneFrame): void
}

/** What a frame the lane can't place on what it delivered is. `live`: maybe of a
 *  change no read has seen yet, which its route reads for. `accounted`: of a change a
 *  start read accounted for. */
type Unplaced = 'live' | 'accounted'

/** A frame the lane delivered, or a start (`prev` null): where its history stood. */
type Entry = { place: number; id: bigint; prev: bigint | null; branch: number }

/** How many delivered frames a lane remembers. A copy reaches the lane next to its first
 *  copy, as one script publishes a commit on each of its channels, unless a new route
 *  held it while its start read ran: 32 deliveries' time. */
const RING_SIZE = 32
// Redis Cluster forwards a channel's frames from the old and the new slot owner over
// separate bus links during a reshard or a failover, so the old owner's last frame
// can arrive after the new owner's first.
const REORDER_WAIT_MS = 1_000
const NO_START: LaneStart = { place: 0, id: NO_ID }

/** A route ready on a lane: at `start` (none: the lane had no commit), with the
 *  frames that reached it before (`early`), `passed` counting a frame its start
 *  passed by. `history`: the history its start was read from, by default the one the
 *  lane follows; `resumedFrom`: the history of a resuming route's last start, which
 *  a lane new to it had no commit on. */
type LaneReady = {
  start: LaneStart | undefined
  early: LaneFrame[]
  resuming: boolean
  passed: (frame: LaneFrame) => number
  history?: string
  resumedFrom?: string
}

/**
 * One lane's order for one consumer, across its subscriptions on the connection that
 * carry it. Redis pub/sub keeps no log and a failover may promote a replica that lacks
 * the last commits, so a frame's place alone can't tell a copy or a late frame from the
 * history that replaced the delivered one. Each frame names its commit and the one before
 * it, and the lane remembers its last `RING_SIZE` deliveries: a frame it can tell is a
 * copy or a hole's late original is dropped, a frame that continues what it
 * delivered is delivered, and where it can't tell which history a frame belongs to, its
 * route reads where its key stands first; then the lane delivers and follows the frame.
 * It never picks one history over another.
 */
class LaneHistory {
  /** The routes it delivers through: it lives while one holds it. */
  readonly routes = new Set<LaneRoute>()
  /** The history it follows, from its last start or a proof that its key lost
   *  nothing in a move: null before its first. */
  follows: string | null = null
  /** When the last message it delivered was published, by Redis's clock; before its first, when it began, by this
   *  server's. */
  heardUntil = Date.now()
  private last = 0
  private tip = NO_ID
  private branch = 0
  private branches = 0
  /** The highest place the ring let go of: above it, every frame delivered
   *  at a place is still in the ring. */
  private evicted = 0
  /** A resume followed a start below `last`: the next delivery is a rewind. */
  private rewindPending = false
  /** The tip is a start a resume followed, whose own commit the lane never delivered. */
  private tipOwed = false
  /** Empty until its first start or frame. */
  private readonly ring: Entry[] = []
  /** The ring's oldest entry, once it is full. */
  private oldest = 0
  /** The frames past a missing one, by place, until it arrives or the wait ends. */
  private parked: Map<number, LaneFrame[]> | null = null
  private releaseTimer: ReturnType<typeof setTimeout> | null = null

  /** Its last commit: the one it delivered or skipped to last, or its start. */
  get position(): LaneStart {
    return { place: this.last, id: this.tip }
  }

  /** The lowest place it remembers. */
  get oldestPlace(): number {
    return Math.min(...this.ring.map(({ place }) => place))
  }

  get done(): boolean {
    return this.routes.size === 0
  }

  /** `route` is ready as `ready` says. On a first establish, the early frames its
   *  start covers are dropped and the rest go out. A start of another history than
   *  the lane follows is followed as a history it never saw; on its own history, a
   *  resume compares the start with what the lane delivered, and a route that
   *  joins a running lane drops only what its start covers that the lane is past. */
  establish(route: LaneRoute, ready: LaneReady): void {
    const { start, early, resuming, passed } = ready
    const history = ready.history ?? this.follows ?? ''
    const resumedFrom = ready.resumedFrom ?? history
    const first = this.ring.length === 0
    if (first) {
      if (resuming) {
        this.follows = resumedFrom
        // A lane new to a resuming route had no commit when the route was last ready.
        this.follow(NO_START, null, 0)
      } else {
        this.follows = history
        this.follow(start ?? NO_START, null, 0)
      }
    }
    const switched = this.follows !== null && this.follows !== history
    this.follows = history
    if (switched) return this.switchTo(start ?? NO_START, early, passed)
    if (resuming) return this.resume(start ?? NO_START, early, passed)
    let covered: Set<LaneFrame> | null = null
    if (start !== undefined) covered = coveredBy(start, early)
    for (const frame of early) {
      if (covered?.has(frame) && frame.place <= this.last) route.dropped(frame)
      // The read that started the lane saw these frames' history.
      else if (first) this.offer(frame, Number.POSITIVE_INFINITY, 'accounted')
      else this.offer(frame, passed(frame))
    }
  }

  /** Frames a route that left brought and the lane didn't decide yet: they go on
   *  through a route that stays, which no read was made for yet. */
  adopt(frames: LaneFrame[]): void {
    const [via] = this.routes
    assert(via !== undefined)
    for (const frame of frames) this.offer({ ...frame, via, passedBefore: null })
  }

  /** A frame, decided by the first row that matches. `passedBefore` is the highest place
   *  its route brought the lane before it; a frame the lane held has passed. `unplaced`:
   *  what the frame is if the lane can't place it. */
  offer(frame: LaneFrame, passedBefore = Number.POSITIVE_INFINITY, unplaced: Unplaced = 'live'): void {
    // A lane with no commit when its route went live: every one of its
    // commits is after, on that route's history.
    if (this.ring.length === 0) {
      this.follows = frame.via.history
      this.follow(NO_START, null, 0)
    }
    this.decide(frame, passedBefore, unplaced)
    this.drain()
  }

  /** Whether the lane delivered `start`'s commit, or started or stands at it: once it has
   *  one, it knows no start without. */
  knows({ place, id }: LaneStart): boolean {
    if (id === NO_ID) return this.tip === NO_ID
    return (place === this.last && id === this.tip) || this.knowsAt(place, id)
  }

  /** The route is gone: its parked frames go on through a route that stays, as a later
   *  route never brings what was published before it subscribed. */
  leave(route: LaneRoute): void {
    this.routes.delete(route)
    if (this.parked !== null) {
      const [other] = this.routes
      for (const [place, frames] of this.parked) {
        const kept: LaneFrame[] = []
        for (const frame of frames) {
          if (frame.via !== route) kept.push(frame)
          else if (other) kept.push({ ...frame, via: other })
        }
        if (kept.length > 0) this.parked.set(place, kept)
        else this.parked.delete(place)
      }
      if (this.parked.size === 0) this.dropParked()
    }
    if (this.done) this.dropParked()
  }

  private decide(frame: LaneFrame, passedBefore: number, unplaced: Unplaced): void {
    const { place, id, prev, via } = frame
    // copy, or the owed start's own commit
    if (id === this.tip) {
      if (this.tipOwed) return this.deliver(frame, this.branch)
      return via.dropped(frame)
    }
    // next
    if (place === this.last + 1 && prev === this.tip) return this.deliver(frame, this.branch)
    // copy
    if (this.delivers(id)) return via.dropped(frame)
    // old: the late original of a hole
    if (this.knowsAt(place, id)) return via.dropped(frame)
    // branch
    const branch = this.branchOf(prev)
    if (branch !== undefined) {
      if (!this.forks(frame, branch)) return this.deliver(frame, branch)
      return this.unplaced(frame, passedBefore, unplaced, () => this.deliver(frame, ++this.branches))
    }
    // unseen: a copy whose first delivery left the ring can't be told from a new frame. A
    // frame at or below its own route's highest place is that route's rewind, one node's
    // in-order stream going back, so it is decided below. A frame offered again after its
    // route's read was brought by that route once, before.
    if (place <= this.evicted && place > (frame.passedBefore ?? passedBefore)) {
      return this.unplaced(frame, passedBefore, unplaced, () => via.dropped(frame))
    }
    if (place > this.last + 1) return this.park(frame)
    // unknown
    this.unplaced(frame, passedBefore, unplaced, () => this.deliver(frame, ++this.branches))
  }

  /** A frame the lane can't place, decided by `decide` once a read saw its history.
   *  Below a start the lane follows and never delivered, or offered again after its
   *  route's read, it is of what a read saw. */
  private unplaced(frame: LaneFrame, passedBefore: number, unplaced: Unplaced, decide: () => void): void {
    const seen = (this.tipOwed && frame.place < this.last) || frame.passedBefore !== null
    if (unplaced === 'live' && !seen) return frame.via.forked({ ...frame, passedBefore })
    decide()
  }

  /** Whether `frame`, which continues a delivered frame on `branch`, splits that
   *  history: another delivered frame continues the same one, or the ring knows another
   *  frame at its place on that branch. */
  private forks({ place, id, prev }: LaneFrame, branch: number): boolean {
    for (const entry of this.ring) {
      if (entry.prev === prev && entry.id !== id) return true
      if (entry.branch !== branch) continue
      if (entry.place === place && entry.id !== id) return true
      if (entry.place === place + 1 && entry.prev !== null && entry.prev !== id) return true
    }
    return false
  }

  private deliver(frame: LaneFrame, branch: number): void {
    const rewound = this.rewindPending || frame.place <= this.last
    this.rewindPending = false
    this.follow(frame, frame.prev, branch)
    this.heardUntil = frame.info.timestamp
    frame.via.deliver(frame, rewound)
  }

  private follow({ place, id }: LaneStart, prev: bigint | null, branch: number): void {
    this.last = place
    this.tip = id
    this.tipOwed = false
    this.branch = branch
    if (this.ring.length < RING_SIZE) {
      this.ring.push({ place, id, prev, branch })
      return
    }
    const entry = this.ring[this.oldest]
    assert(entry !== undefined)
    this.evicted = Math.max(this.evicted, entry.place)
    entry.place = place
    entry.id = id
    entry.prev = prev
    entry.branch = branch
    this.oldest = (this.oldest + 1) % RING_SIZE
  }

  /** Whether the ring holds a delivered frame with `id`. */
  private delivers(id: bigint): boolean {
    for (const entry of this.ring) if (entry.prev !== null && entry.id === id) return true
    return false
  }

  /** Whether the ring knows `id` at `place`: delivered or started there, or named
   *  as the frame before a delivered one. */
  private knowsAt(place: number, id: bigint): boolean {
    for (const entry of this.ring) {
      if (entry.place === place && entry.id === id) return true
      if (entry.place === place + 1 && entry.prev === id) return true
    }
    return false
  }

  /** The branch of the newest entry with `id`, if the ring holds one. */
  private branchOf(id: bigint): number | undefined {
    for (let i = 1; i <= this.ring.length; i++) {
      const entry = this.ring[(this.oldest - i + this.ring.length) % this.ring.length]
      if (entry?.id === id) return entry.branch
    }
    return undefined
  }

  /** The route's lost connection ended at `start`: ahead of the lane, what the route read or
   *  its new subscription brought goes out, past what neither did; at a place the lane knows,
   *  the next frame decides; anywhere else another history replaced what it delivered, and
   *  the lane follows the start. */
  private resume(start: LaneStart, early: LaneFrame[], passed: (frame: LaneFrame) => number): void {
    let rest = early
    if (start.place > this.last) {
      // From the lowest: below `last`, a history the lane never saw can
      // have reached the new subscription too.
      const arrived: LaneFrame[] = []
      rest = []
      for (const frame of early) {
        if (frame.place <= start.place) arrived.push(frame)
        else rest.push(frame)
      }
      for (const frame of arrived.sort((a, b) => a.place - b.place)) {
        this.skipTo(frame)
        this.decide(frame, passed(frame), 'accounted')
      }
      if (start.place > this.last) this.follow(start, null, this.branch)
    } else if (!this.knows(start)) {
      if (start.place < this.last) this.rewindPending = true
      this.follow(start, null, ++this.branches)
      this.tipOwed = start.id !== NO_ID
      rest = [...early].sort((a, b) => a.place - b.place)
    }
    for (const frame of rest) this.offer(frame, passed(frame))
  }

  /** The route starts at `start` of another history than the lane followed, which its
   *  key was told of: no count holds across two histories, so the lane follows the start
   *  as a history it never saw, unless it stands at the start. A frame at or below the
   *  start is of the change that read saw. */
  private switchTo(start: LaneStart, early: LaneFrame[], passed: (frame: LaneFrame) => number): void {
    if (!(start.place === this.last && start.id === this.tip)) {
      if (start.place < this.last) this.rewindPending = true
      const owed = start.id !== NO_ID && !this.knowsAt(start.place, start.id)
      this.follow(start, null, ++this.branches)
      this.tipOwed = owed
    }
    for (const frame of [...early].sort((a, b) => a.place - b.place)) {
      let unplaced: Unplaced = 'live'
      if (frame.place <= start.place) unplaced = 'accounted'
      this.offer(frame, passed(frame), unplaced)
    }
  }

  /** Steps past the missing frames before `frame`, unless the ring knows its predecessor. */
  private skipTo(frame: LaneFrame): void {
    if (frame.place <= this.last + 1 || this.branchOf(frame.prev) !== undefined) return
    this.last = frame.place - 1
    this.tip = frame.prev
  }

  private park(frame: LaneFrame): void {
    this.parked ??= new Map()
    const frames = this.parked.get(frame.place)
    if (frames === undefined) this.parked.set(frame.place, [frame])
    else frames.push(frame)
    this.releaseTimer ??= unrefTimer(setTimeout(() => this.waitEnded(), REORDER_WAIT_MS))
  }

  /** The parked frames that now follow in order. */
  private drain(): void {
    while (this.parked !== null && !this.done) {
      const frames = this.parked.get(this.last + 1)
      if (frames === undefined) break
      this.parked.delete(this.last + 1)
      for (const frame of frames) {
        if (this.routes.has(frame.via)) this.decide(frame, Number.POSITIVE_INFINITY, 'live')
      }
    }
    if (this.parked?.size === 0) this.dropParked()
  }

  /** What the lane waited for isn't coming: the routes of the parked frames read it. */
  private waitEnded(): void {
    const { parked } = this
    assert(parked !== null)
    this.dropParked()
    for (const frames of parked.values()) {
      for (const frame of frames) frame.via.forked(frame)
    }
  }

  /** Also as the connection is lost: once back, the routes read what is missing, the parked
   *  frames with it. */
  dropParked(): void {
    if (this.releaseTimer !== null) clearTimeout(this.releaseTimer)
    this.releaseTimer = null
    this.parked = null
  }
}

/** The early frames a start covers: its own frame and every one before it,
 *  by the ids each names before it. */
function coveredBy(start: LaneStart, early: LaneFrame[]): Set<LaneFrame> {
  const byId = new Map(early.map((frame) => [frame.id, frame]))
  const covered = new Set<LaneFrame>()
  for (let frame = byId.get(start.id); frame !== undefined; frame = byId.get(frame.prev)) {
    covered.add(frame)
  }
  return covered
}
