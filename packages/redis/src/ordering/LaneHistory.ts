export { LaneHistory, replayInOrder }
export type { LaneFrame, LaneRoute, Replay }

import type { OrderingInfo } from 'telefunc/__internal'
import { HeardSenders, unrefTimer } from 'telefunc/__internal'
import { assert } from '../assert.js'
import { isSameId, nameOf, NO_MESSAGE, type MessageId } from './messageId.js'
import { NO_START, type LaneRecord, type LaneStart } from './orderRecord.js'

/** A frame as its route decoded it: its lane key on the route's channel (`''` on a
 *  channel of one lane), its place, its message and the one before it on its lane, and the
 *  commit's fence token, if armed. `reread`: its route read where its key stands after the
 *  frame came, or read it itself, so what that read saw accounts for it. */
type LaneFrame = {
  lane: string
  place: number
  id: MessageId
  prev: MessageId
  payload: Uint8Array
  info: OrderingInfo
  token: string | null
  via: LaneRoute
  reread: boolean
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
  /** The frame doesn't follow what the lane got: the route reads where its key stands and
   *  what it missed, as after a cut, and offers the frame again after that read. */
  forked(frame: LaneFrame): void
}

// Redis Cluster forwards a channel's frames from the old and the new slot owner over
// separate bus links during a reshard or a failover, so the old owner's last frame
// can arrive after the new owner's first.
const REORDER_WAIT_MS = 1_000

/** A route ready on a lane: at `start` (none: the lane had no commit), read from `history`,
 *  with the frames that reached it before (`early`) and those it read. */
type LaneReady = {
  start: LaneRecord | undefined
  early: LaneFrame[]
  resuming: boolean
  history: string
}

/**
 * One lane's order for one consumer, across its subscriptions on the connection that
 * carry it. It delivers in the order of the places, and drops a message whose sender's
 * number isn't higher than the last it got from that sender: a copy, as a sender's
 * numbers go up with the places. A failover may promote a replica that lacks the last
 * commits, so places alone don't tell what follows: each frame names the one before it, and
 * where that isn't the last one here, its route reads where its key stands first.
 */
class LaneHistory {
  /** The routes it delivers through: it lives while one holds it. */
  readonly routes = new Set<LaneRoute>()
  /** The history it follows: null before its first. */
  follows: string | null = null
  private readonly begunAt = Date.now()
  /** Its last commit: the one it delivered or skipped to last, or its start. */
  private last: LaneStart = NO_START
  /** When Redis made the last commit it got: it got every reliable one made before. */
  heardUntil = 0
  /** The place of the last one it delivered, or of its first start. */
  private delivered = 0
  private readonly senders = new HeardSenders()
  /** The frames past a missing one, by place, until it arrives or the wait ends. */
  private parked: Map<number, LaneFrame[]> | null = null
  private releaseTimer: ReturnType<typeof setTimeout> | null = null

  get place(): number {
    return this.last.place
  }

  get done(): boolean {
    return this.routes.size === 0
  }

  /** `route` is ready as `ready` says. What its start covers was published before a first
   *  subscription; one that resumes brings what the lane missed. */
  establish(route: LaneRoute, ready: LaneReady): void {
    replayInOrder([this.replay(route, ready)])
  }

  /** Pauses before each frame so another lane sharing its sequence can go first. */
  *replay(route: LaneRoute, { start = NO_START, early, resuming, history }: LaneReady): Replay {
    if (this.follows === null) {
      this.follows = history
      // A lane new to a resuming route had no commit when the route was last ready.
      if (!resuming) {
        this.last = start
        this.delivered = start.place
        this.heardUntil = start.reliable.timestamp
        this.senders.hear(start.id)
      }
    }
    const replaced = this.isReplacedBy(start, history)
    this.follows = history
    const covered: LaneFrame[] = []
    const rest: LaneFrame[] = []
    for (const frame of early) {
      if (frame.reread || frame.place <= start.place) covered.push(frame)
      else rest.push(frame)
    }
    if (resuming) {
      let { last } = this
      if (replaced || start.place > last.place) last = start
      for (const frame of this.missed(covered)) {
        yield frame.info.seq
        this.deliver(frame)
      }
      this.last = last
      this.heardUntil = Math.max(this.heardUntil, start.reliable.timestamp)
    } else {
      for (const frame of covered) {
        if (frame.place <= this.last.place) route.dropped(frame)
        else rest.push(frame)
      }
    }
    for (const frame of rest) {
      yield frame.info.seq
      this.offer(frame)
    }
  }

  /** Frames a route that left brought and the lane didn't decide yet: they go on
   *  through a route that stays. */
  adopt(frames: LaneFrame[]): void {
    const [via] = this.routes
    assert(via !== undefined)
    for (const frame of frames) this.offer({ ...frame, via, reread: false })
  }

  /** A frame, as it arrives. */
  offer(frame: LaneFrame): void {
    // A lane with no commit when its route went live: every one of its
    // commits is after, on that route's history.
    this.follows ??= frame.via.history
    this.decide(frame)
    this.drain()
  }

  isAt({ place, id }: LaneStart): boolean {
    return place === this.last.place && isSameId(id, this.last.id)
  }

  /** Whether the lane got the commit `at`, or stands at it. */
  has(at: LaneStart): boolean {
    // Of a message sent again, it can have got another try's.
    return this.isAt(at) || (!at.id.again && this.heard(at.id))
  }

  /** `kept`, what Redis keeps of a history that replaced a part of the lane's, from after the last
   *  commit both have. `shared`: there is one. */
  missedOf(kept: LaneFrame[]): { shared: boolean; missed: LaneFrame[] } {
    const after = kept.findLastIndex((frame) => this.has(frame)) + 1
    const next = kept.findLastIndex(({ place, prev }) => this.has({ place: place - 1, id: prev }))
    if (after > 0 || next !== -1) return { shared: true, missed: kept.slice(Math.max(after, next)) }
    // From a sender the lane never heard, it can be from before the lane began.
    const missed = kept.filter(({ id, info }) => this.senders.lastOf(id.sender) > 0 || info.timestamp >= this.begunAt)
    return { shared: false, missed }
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

  private heard({ sender, count }: MessageId): boolean {
    return count > 0 && count <= this.senders.lastOf(sender)
  }

  /** Whether a history that stands at `start` lacks some of what the lane got. */
  private isReplacedBy(start: LaneStart, history: string): boolean {
    if (this.follows !== history) return !this.isAt(start)
    return start.place <= this.last.place && !this.has(start)
  }

  private decide(frame: LaneFrame): void {
    const { place, id, prev, via } = frame
    if (place > this.last.place + 1) return this.park(frame)
    const follows = this.isAt({ place: place - 1, id: prev })
    if (this.heard(id)) {
      if (follows) this.last = { place, id }
      return via.dropped(frame)
    }
    if (follows) return this.deliver(frame)
    via.forked(frame)
  }

  /** What the lane missed, by place, each once. */
  private missed(frames: LaneFrame[]): Iterable<LaneFrame> {
    const missed = new Map<string, LaneFrame>()
    // All are judged first: two histories' places don't order one sender's messages.
    for (const frame of frames.sort((a, b) => a.place - b.place)) {
      const name = nameOf(frame.id)
      if (this.heard(frame.id) || missed.has(name)) frame.via.dropped(frame)
      else missed.set(name, frame)
    }
    return missed.values()
  }

  private deliver(frame: LaneFrame): void {
    const { place, id, info, via } = frame
    const rewound = place <= this.delivered
    this.last = { place, id }
    this.delivered = place
    this.heardUntil = Math.max(this.heardUntil, info.timestamp)
    this.senders.hear(id)
    via.deliver(frame, rewound)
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
      const next = this.last.place + 1
      const frames = this.parked.get(next)
      if (frames === undefined) break
      this.parked.delete(next)
      for (const frame of frames) {
        if (this.routes.has(frame.via)) this.decide(frame)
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

type Replay = Generator<number, void>

/** A Broadcast key has one sequence across its text and binary lanes. */
function replayInOrder(lanes: Replay[]): void {
  const heads = lanes.map((lane) => ({ lane, next: lane.next() }))
  for (;;) {
    let first
    let seq = Infinity
    for (const head of heads) {
      if (head.next.done || head.next.value >= seq) continue
      seq = head.next.value
      first = head
    }
    if (first === undefined) return
    first.next = first.lane.next()
  }
}
