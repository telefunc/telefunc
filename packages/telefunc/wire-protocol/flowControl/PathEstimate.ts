export { PathEstimate, Ingress, Demands, countsFrontier, eventBytes, eventFrameBytes, recordBytes }
export type { IngressOwner, Sizes }

import {
  CHANNEL_PING_INTERVAL_MS,
  LOSSY_CONFIRM_SLACK_MS,
  LOSSY_RTT_WINDOW_MS,
  WIRE_MARK_GAP_MS,
  WIRE_MARK_MIN_BYTES,
  WIRE_PIECE_MAX_BYTES,
  WIRE_PIECE_MIN_BYTES,
  WIRE_SEND_AHEAD_MIN_BYTES,
  WIRE_SEND_AHEAD_ROUND_TRIPS,
  WIRE_TURN_MS,
} from '../constants.js'
import { encode, type Demand, type GrantRow, type Receipt, type ReceiptReq } from '../wire/frame.js'
import { HEADER, SEQ_SPAN } from '../wire/header.js'
import { TAG } from '../wire/tags.js'
import { assertProtocol } from '../wire/protocolViolation.js'
import type { Urgency } from './credit.js'

// Both ends count a direction's bytes the same way: what each record costs on its carrier, less the feedback that
// says what arrived, which would otherwise count itself forever. A WebSocket record costs its frame's bytes, without
// the LENGTH a message puts ahead of it; an SSE event `eventBytes`; an upload record `recordBytes`.

/** Whether `frame` counts toward the bytes a receipt says were read: not a RECEIPT, a RECEIPT_REQ or a bare PING or
 *  PONG. Such a frame still takes its time on the wire, but nothing waits for a receipt of it. */
function countsFrontier(frame: Uint8Array): boolean {
  const tag = frame[0]
  if (tag === TAG.RECEIPT || tag === TAG.RECEIPT_REQ) return false
  return !((tag === TAG.PING || tag === TAG.PONG) && frame.byteLength === HEADER)
}

/** An SSE event's bytes for a record of `bytes`, base64url unpadded. */
function eventBytes(bytes: number): number {
  return 8 + Math.ceil((4 * bytes) / 3)
}

/** The most bytes of a record an SSE event of `size` carries: `eventBytes`' inverse. */
function eventFrameBytes(size: number): number {
  return Math.max(0, Math.floor((3 * (size - 8)) / 4))
}

/** An upload record's bytes for a frame of `bytes`, its u32 length ahead of it. */
function recordBytes(bytes: number): number {
  return 4 + bytes
}

/** A RECEIPT_REQ handed to the carrier: where it stands among the bytes sent, when it went, the busy run it went in,
 *  whether data waited for room since the mark before it, whether it asks, whether it rides, and for an ask till a
 *  receipt reads past it, where and when its busy run began. As it went: what the receiver had said it read, when it
 *  last said more, and when the mark that said so went, which its receipt's delivery rate spans. */
type Mark = {
  id: number
  end: number
  at: number
  busy: number
  held: boolean
  asks: boolean
  rides: boolean
  from: Start | null
  tookAt: number
  deliveredAt: number
  firstSentAt: number
}
/** What a sender saw of its path: no queue (`calm`), a push with no rate to bound it (`measuring`), or a queue, or a
 *  lossy value held for room (`contested`). */
type PathState = 'calm' | 'measuring' | 'contested'
/** Where among the bytes sent, and when, the passes since the last that ended with nothing waiting began. */
type Start = { sent: number; at: number }
/** How a sender cuts what it hands (`PathEstimate.sizes`). */
type Sizes = { piece: number; turn: number; whole: number }

/** How many marks a sender remembers: a receipt names the newest and an earlier one, never an older one than this. */
const MARKS_KEPT = 16
/** How many delivery rates the capacity keeps the fastest of. */
const BUSY_ROUNDS = 10
/** Spans shorter than this say nothing of a rate: the coarsest clock a browser gives a page. */
const CLOCK_MS = 1
/** A forward leg this much past its least, or a quarter of the base round trip if more, is a queue where the arrivals
 *  between two marks fell this much further behind their sends. */
const QUEUE_SLACK_MS = 5
/** The gains on a contested path's lossy pace, a round trip each: past the capacity to probe for more, under it to drain
 *  the probe's queue, then at it. */
const LOSSY_GAIN = 1.25
const LOSSY_DRAIN_GAIN = 0.75
const GAIN_CYCLE = [LOSSY_GAIN, LOSSY_DRAIN_GAIN, 1, 1, 1, 1, 1, 1]
/** How many quiet rounds in a row, a round trip apart with no value held, bring a contested path back to calm. */
const QUIET_ROUNDS = 4
/** A riding mark that arrived this much later after the one before than it was sent, or an eighth of the time between
 *  their sends if more, spread out behind a queue. */
const SPREAD_SLACK_MS = 30

/** One direction of a wire as its sender knows it: what it handed, what the receiver said it read, the round trip of
 *  its marks and the rate the path carried between two of them while data kept coming. Its receiver dates arrivals
 *  and sends facts; it runs no estimate of its own for this direction. */
class PathEstimate {
  /** The bytes handed to the carrier that count (`countsFrontier`), and those the receiver said it read. */
  sent = 0
  took = 0
  /** What the receiver had read when a busy run last began on an empty path. */
  private tookAtEmpty = 0
  /** Where and when the passes since the last that ended with nothing waiting began; null before their first bytes. */
  private from: Start | null = null
  private readonly marks: Mark[] = []
  private nextMark = 1
  private lastMarkAt = Number.NEGATIVE_INFINITY
  private markedUpTo = 0
  /** The busy run under way, by the first mark it sends: data handed onto an empty path, after a pass that ended with
   *  nothing waiting, starts the next. Two marks of one busy run bound a rate. */
  private busy = 1
  /** Data waited for room since the last mark: the rate up to the next is the path's, not only what the sender had. */
  private held = false
  /** A lossy value went since the last mark: a mark may ride its bytes, for the receiver to time. */
  private lossyWent = false
  /** In bytes per ms, the fastest delivery rate of the last `BUSY_ROUNDS` receipts; 0 until one measures it. A quiet path
   *  keeps it, as a prior once it stood idle (`onPrior`). */
  private capacity = 0
  private readonly rounds: number[] = []
  /** When a receipt last said more was read, and when the mark it timed went: a delivery rate spans from them. */
  private deliveredAt = 0
  private firstSentAt = 0
  /** When the pace lets the next lossy value go. */
  private lossyAt = 0
  private state: PathState = 'calm'
  /** The quiet rounds in a row, and when the last began. */
  private quietRounds = 0
  private quietRoundAt = Number.NEGATIVE_INFINITY
  /** The capacity is a prior: kept across an idle past `LOSSY_RTT_WINDOW_MS`, till a receipt confirms or replaces it,
   *  lossy values go at its pace. */
  private onPrior = false
  /** Where the contested pace is in `GAIN_CYCLE`, and when that round began. */
  private cycle = 0
  private cycleAt = 0
  /** In the probe's round: the capacity as it began, and whether a lossy value waited for it. */
  private probeStartCap = 0
  private probeHeld = false
  /** In ms, how late the receipts came lately past the base round trip, but for a forward queue: its feedback's service
   *  gap. */
  private gap = 0
  /** In ms, how late the receipts came lately on their way back, past its least: what a grant waits on its way to this
   *  side, a page's busy main thread among it. Part of `gap`. */
  private backGap = 0
  /** Each leg's least of the last `LOSSY_RTT_WINDOW_MS`, offset by the clocks': the forward leg's excess over it is the
   *  queue ahead of this side's data, the way back's what a receipt waited on its way, a page's POST outbox among it. A
   *  peer clock that drifts, and a route that changed, show within the window. */
  private readonly forwardLeast = new RecentLeast()
  private readonly backLeast = new RecentLeast()
  /** The peer's clock as its last timing read it: its u32 ms, and that on a clock of this path's that doesn't wrap. */
  private peerClock: { ms: number; at: number } | null = null
  /** When a receipt last timed a mark. */
  private heardAt = Number.NEGATIVE_INFINITY
  /** How many receipts in a row saw a forward queue. */
  private queued = 0

  /** `feedbackFloor`: in ms, the least gap of the receiver's receipts: 0 where each goes as it is written, and where
   *  they ride a page's batch POSTs, one out at a time, each a flush throttle after the last, what their batching adds.
   *  Each receipt says it again for the carrier it came on. */
  constructor(private feedbackFloor = 0) {}

  /** The bytes in flight: handed, and not yet said read. */
  get flight(): number {
    return this.sent - this.took
  }

  /** In ms, the least round trip of the last `LOSSY_RTT_WINDOW_MS`, the receiver's hold and the way back's queue taken
   *  out: each leg's least of the window, so a path that slowed shows its new one within the window. */
  get baseRtt(): number {
    return Math.max(CLOCK_MS, this.forwardLeast.least + this.backLeast.least)
  }

  /** Whether a rate is measured. */
  get measured(): boolean {
    return this.capacity > 0
  }

  /** In bytes per ms, what the path carries now: its capacity, less a quarter while a forward queue stands. */
  get rate(): number {
    return this.queued >= 2 ? 0.75 * this.capacity : this.capacity
  }

  /** The round in µs for a RECEIPT_REQ's demand, 0 where no rate is measured: a batch uplink's marks time its POSTs,
   *  not the round its data takes. The base round trip and how late receipts came back lately (`backGap`), which a
   *  grant waits too; how late the receiver read stays out, as a larger window only lengthens it. */
  get roundUs(): number {
    return this.measured ? Math.min(0xffffffff, Math.max(1, Math.round((this.baseRtt + this.backGap) * 1000))) : 0
  }

  /** `units` that count were handed to the carrier now. */
  handed(units: number): void {
    // On an empty path, after a pass that ended with nothing waiting, a busy run begins: what was read before says
    // nothing of it.
    if (this.from === null && this.sent === this.took) {
      const now = performance.now()
      this.busy = this.nextMark
      this.tookAtEmpty = this.took
      // Nothing in flight: the next delivery rate spans from now.
      this.deliveredAt = now
      this.firstSentAt = now
      if (this.quietSince(now) && this.measured) this.resume(now)
    }
    this.from ??= { sent: this.sent, at: performance.now() }
    this.sent += units
  }

  /** A pass over what waits ended, `blocked` where data waits for room or for its carrier to take it: the busy run goes
   *  on, however empty the path gets meanwhile. Otherwise the next bytes start a new one where they go onto an empty
   *  path, so that no rate takes in the time the path stood empty. */
  rests(blocked: boolean): void {
    this.held ||= blocked
    this.from = blocked ? (this.from ?? { sent: this.sent, at: performance.now() }) : null
  }

  /** `units` handed, that ended at `end`, never reach the carrier: the marks handed behind them stand that much nearer. */
  takenBack(units: number, end: number): void {
    this.sent -= units
    if (this.markedUpTo >= end) this.markedUpTo -= units
    for (const mark of this.marks) if (mark.end >= end) mark.end -= units
  }

  /** Takes the RECEIPT_REQ due at `now` after what was just handed, if any. Where `blocked` with bytes in flight, by data
   *  that waits for room an ask, by a lossy value a prompt mark, as only a receipt frees room, unless a mark its receiver
   *  answers at once is unanswered. Otherwise a prompt mark: while contested, a round after the last mark, so that each
   *  round is timed; else once half the send-ahead went unmarked, or for the second mark of a busy run before a rate is
   *  measured, so that its train is timed at both ends. Else, where a lossy value went, a riding mark, a round after the
   *  last, and no sooner than the receiver could tell a queue from its own wait. A prompt mark goes a feedback floor
   *  after the last. */
  takeDueMark(now: number, blocked: 'data' | 'lossy' | null): Uint8Array<ArrayBuffer> | null {
    if (blocked !== null) {
      if (this.flight === 0 || this.answering) return null
      return this.mark(now, blocked === 'data' ? { roundUs: this.roundUs, rows: [] } : null)
    }
    const unmarked = this.sent - this.markedUpTo
    if (unmarked === 0) return null
    const since = now - this.lastMarkAt
    if (since >= this.feedbackFloor && this.prompts(unmarked, since)) {
      // A push with no rate: its receipts measure the path.
      if (!this.measured && this.state === 'calm') this.state = 'measuring'
      return this.mark(now)
    }
    return this.lossyWent && since >= Math.max(this.round, LOSSY_CONFIRM_SLACK_MS / 2) ? this.ride(now) : null
  }

  /** Whether `unmarked` bytes, `since` ms after the last mark, call for a prompt mark (`takeDueMark`). */
  private prompts(unmarked: number, since: number): boolean {
    if (this.state !== 'calm' && since >= this.cadence) return true
    // Its receipt's delivery rate spans the busy run from its start, so the run's bytes make its train.
    const secondOfRun = !this.measured && this.nextMark === this.busy + 1 && this.flight >= WIRE_MARK_MIN_BYTES
    if (secondOfRun) return true
    return unmarked >= WIRE_MARK_MIN_BYTES && since >= WIRE_MARK_GAP_MS && 2 * unmarked >= this.room() + this.flight
  }

  /** Whether a mark its receiver answers at once is unanswered: an ask, or where receipts go as they are written, any
   *  mark that doesn't ride. */
  private get answering(): boolean {
    return this.marks.some((mark) => mark.end > this.took && !mark.rides && (mark.asks || this.feedbackFloor === 0))
  }

  /** A RECEIPT_REQ to hand now, at `now`, behind what was handed, with the `demand` of credit or room run out if any. */
  mark(now: number, demand: Demand | null = null): Uint8Array<ArrayBuffer> {
    const from = demand?.rows.length === 0 ? this.from : null
    return encode.receiptReq(this.track(now, { asks: demand !== null, rides: false, from }), demand)
  }

  /** A RECEIPT_REQ that rides, to hand now, at `now`: its receiver answers it with what it sends next, and times its
   *  arrival against the last one's for a queue. */
  private ride(now: number): Uint8Array<ArrayBuffer> {
    return encode.ridingReceiptReq(this.track(now, { asks: false, rides: true, from: null }), Math.floor(now) >>> 0)
  }

  /** Keeps a mark handed at `now` behind what was handed, and returns its id. */
  private track(now: number, { asks, rides, from }: { asks: boolean; rides: boolean; from: Start | null }): number {
    const id = this.nextMark
    this.nextMark = this.nextMark === 0xffffffff ? 1 : this.nextMark + 1
    const { took: tookAt, deliveredAt, firstSentAt } = this
    this.marks.push({
      id,
      end: this.sent,
      at: now,
      busy: this.busy,
      held: this.held,
      asks,
      rides,
      from,
      tookAt,
      deliveredAt,
      firstSentAt,
    })
    this.held = false
    this.lossyWent = false
    if (this.marks.length > MARKS_KEPT) this.marks.shift()
    this.lastMarkAt = now
    this.markedUpTo = this.sent
    return id
  }

  /** Takes a RECEIPT that arrived at `at` on a carrier of `feedbackFloor`. Returns whether it said more was read. */
  receipt({ frontier, timing }: Receipt, at: number, feedbackFloor = this.feedbackFloor): boolean {
    this.feedbackFloor = feedbackFloor
    const newly = (frontier - this.took) >>> 0
    // A receipt older than the newest says nothing new; one past what was sent is the peer's error.
    if (newly >= SEQ_SPAN / 2) return false
    assertProtocol(newly <= this.flight, 'RECEIPT of more than was sent')
    this.took += newly
    if (timing === null) return newly > 0
    const mark = this.marks.find((each) => each.id === timing.mark)
    if (mark === undefined) return newly > 0
    assertProtocol(mark.end <= this.took, 'RECEIPT of a mark past what it read')
    const { span } = timing
    const prior = span === null ? undefined : this.marks.find((each) => each.id === span.mark)
    const spanned = span !== null && prior !== undefined && prior.busy === mark.busy && mark.end > prior.end
    const sentIn = spanned ? mark.at - prior.at : 0
    const arrivedIn = spanned ? span.us / 1000 : 0
    const spreads = spanned && arrivedIn - sentIn > QUEUE_SLACK_MS
    this.time(mark, timing.arrivedMs, timing.writtenMs, at, spreads)
    // The delivery rate: what was read since the mark went, over the longer of the span its sends took and the span its
    // receipts took.
    const delivered = this.took - mark.tookAt
    const elapsed = Math.max(mark.at - mark.firstSentAt, at - mark.deliveredAt)
    this.deliveredAt = at
    this.firstSentAt = mark.at
    // A round where nothing waited for room, no queue stood and the path didn't spread out measured the sender.
    const pathBound = mark.held || this.queued > 0 || spreads
    if (delivered > 0 && elapsed >= CLOCK_MS) this.sampled(delivered, elapsed, pathBound)
    return newly > 0
  }

  /** A mark sent at `mark.at` arrived at `arrivedMs` and its receipt went at `writtenMs`, both of the peer's clock, and
   *  came back at `at`: `(a − s) − (w − r)` is the round trip without the peer's hold, which for a mark that rides is
   *  the wait for a message to ride, not a gap in its feedback. `spreads`: the arrivals since the mark its receipt spans
   *  fell `QUEUE_SLACK_MS` further behind their sends. */
  private time(mark: Mark, arrivedMs: number, writtenMs: number, at: number, spreads: boolean): void {
    const hold = (writtenMs - arrivedMs) >>> 0
    if (hold >= SEQ_SPAN / 2) return
    this.heardAt = at
    // Each leg on both clocks: its least is where nothing waited on it.
    const arrived = this.peerAt(arrivedMs)
    const forward = arrived - mark.at
    const back = at - (arrived + hold)
    this.forwardLeast.add(forward, at)
    this.backLeast.add(back, at)
    // The forward leg and the least way back: a receipt that waited on its way says nothing of the path's.
    const rtt = Math.max(CLOCK_MS, forward + this.backLeast.least)
    const excess = forward - this.forwardLeast.least
    const slack = Math.max(QUEUE_SLACK_MS, this.baseRtt / 4)
    // A late forward leg is a queue where the arrivals spread out, else the reader's own delay, which receipts take.
    const queues = excess > slack && spreads
    this.queued = queues ? this.queued + 1 : 0
    this.onPrior = false
    if (queues) this.contend()
    else this.quiet(mark, at)
    const behind = back - this.backLeast.least
    const late = (mark.rides ? 0 : hold) + behind + (queues ? 0 : excess)
    this.gap = this.gap === 0 ? late : 0.875 * this.gap + 0.125 * late
    this.backGap = this.backGap === 0 ? behind : 0.875 * this.backGap + 0.125 * behind
    // An ask's busy run was read by the time this mark was, the ask itself or one this receipt read past.
    for (const each of this.marks) {
      const { from } = each
      if (from !== null) this.capacity = Math.max(this.capacity, (mark.end - from.sent) / (mark.at - from.at + rtt))
      each.from = null
      if (each === mark) break
    }
  }

  /** The peer's u32 `ms` on a clock that doesn't wrap, read on from its last timing: a wire that hears none for weeks
   *  has ended long before, so two come well within half its span of each other. */
  private peerAt(ms: number): number {
    const at = this.peerClock === null ? 0 : this.peerClock.at + ((ms - this.peerClock.ms) | 0)
    this.peerClock = { ms, at }
    return at
  }

  /** A queue stood, or a lossy value waited for room: lossy values go at the path's pace from now, first draining. */
  private contend(): void {
    this.quietRounds = 0
    if (this.state === 'contested') return
    this.state = 'contested'
    this.cycle = 1
    this.cycleAt = performance.now()
  }

  /** The path stood idle past `LOSSY_RTT_WINDOW_MS` and data comes again at `now`: its capacity is a prior, at whose pace
   *  lossy values go, its probe's first round under way. */
  private resume(now: number): void {
    this.onPrior = true
    this.cycleAt = now
    this.lossyAt = now
    this.probe()
  }

  /** A round of the gain cycle's probe begins. */
  private probe(): void {
    this.cycle = 0
    this.probeStartCap = this.capacity
    this.probeHeld = false
  }

  /** A round of the gain cycle ended. The probe goes on while no queue stands where its round raised the capacity or held
   *  lossy values back: a path that got faster is climbed round by round, till the probe queues. */
  private nextRound(): void {
    if (this.cycle === 0 && this.queued === 0 && (this.probeHeld || this.capacity > this.probeStartCap)) {
      this.probe()
      return
    }
    this.cycle = (this.cycle + 1) % GAIN_CYCLE.length
    if (this.cycle === 0) this.probe()
  }

  /** A receipt at `at` of `mark` saw no queue: a cadence apart from the last, one more quiet round, but on a contested
   *  path where a lossy value was held. `QUIET_ROUNDS` of them bring a contested path back to calm, and two a measuring
   *  one that measured its rate. */
  private quiet(mark: Mark, at: number): void {
    if (this.state === 'contested' && mark.held) {
      this.quietRounds = 0
      return
    }
    if (at - this.quietRoundAt < this.cadence) return
    this.quietRoundAt = at
    this.quietRounds++
    const rounds = this.state === 'contested' ? QUIET_ROUNDS : 2
    if (this.state !== 'calm' && this.measured && this.quietRounds >= rounds) this.state = 'calm'
  }

  /** Whether no receipt timed a mark since `LOSSY_RTT_WINDOW_MS` before `now`. */
  private quietSince(now: number): boolean {
    return now - this.heardAt > LOSSY_RTT_WINDOW_MS
  }

  /** A receipt measured `delivered` bytes in `elapsed` ms, the path's rate where `pathBound`, else only what the sender
   *  had: that says only that the path carries at least it, and measures a path first only from a mark's worth, as a
   *  few bytes say little of it. The fastest of the last `BUSY_ROUNDS` stands. */
  private sampled(delivered: number, elapsed: number, pathBound: boolean): void {
    const rate = delivered / elapsed
    if (!pathBound && (rate < this.capacity || (this.capacity === 0 && delivered < WIRE_MARK_MIN_BYTES))) return
    this.rounds.push(rate)
    if (this.rounds.length > BUSY_ROUNDS) this.rounds.shift()
    this.capacity = Math.max(...this.rounds)
  }

  /** The bytes that may go now. With no rate, a send-ahead's worth that grows with what was read since the path was
   *  last empty, so it doubles each round trip: what the wire sends next, its control frames among them, waits behind
   *  no more than that on a slow link. With a rate, what the path drains in `WIRE_SEND_AHEAD_ROUND_TRIPS` rounds, or in
   *  two turns where that is more: the rate is measured from what the room let go, so a room of a few millisecond
   *  round trips would keep it from rising to the path's. */
  room(): number {
    const { flight } = this
    if (!this.measured || !Number.isFinite(this.baseRtt))
      return WIRE_SEND_AHEAD_MIN_BYTES + this.took - this.tookAtEmpty - flight
    const ahead = Math.max(WIRE_SEND_AHEAD_ROUND_TRIPS * (this.baseRtt + this.ackGap), 2 * WIRE_TURN_MS)
    return Math.max(WIRE_SEND_AHEAD_MIN_BYTES, this.rate * ahead) - flight
  }

  /** How a sender on a wire that pings every `pingMs` cuts what it hands: the largest piece, one that crosses well inside
   *  the ping deadline on the slowest link a wire is kept on; what a turn hands one lane at most, a turn's time at the
   *  rate, a piece before there is one; and the largest frame that goes whole, one that crosses within half a ping
   *  interval at the rate. */
  sizes(pingMs: number): Sizes {
    const share = Math.min(1, pingMs / CHANNEL_PING_INTERVAL_MS)
    const piece = Math.max(WIRE_PIECE_MIN_BYTES, Math.floor(WIRE_PIECE_MAX_BYTES * share))
    if (!this.measured) return { piece, turn: piece, whole: piece }
    const turn = Math.max(WIRE_PIECE_MIN_BYTES, this.rate * WIRE_TURN_MS)
    return { piece, turn, whole: Math.max(piece, (this.rate * pingMs) / 2) }
  }

  /** In ms, the base round trip, 0 before one is timed. */
  private get round(): number {
    return Number.isFinite(this.baseRtt) ? this.baseRtt : 0
  }

  /** In ms, how often a measuring or contested path's receipts time it, each a round of its gain cycle: a round trip,
   *  and no more often than a prompt mark goes. */
  private get cadence(): number {
    return Math.max(this.round, WIRE_MARK_GAP_MS, this.feedbackFloor)
  }

  /** In ms, how late a receipt comes past the base round trip: its service gap, and at least the feedback's floor. */
  private get ackGap(): number {
    return Math.max(this.gap, this.feedbackFloor)
  }

  /** In ms, how late a receipt comes on its way back past its least, and at least the feedback's floor: the gap a lossy
   *  value allows for, which a reader late on its own data, a forward delay, doesn't widen. */
  private get feedbackGap(): number {
    return Math.max(this.backGap, this.feedbackFloor)
  }

  /** Whether a lossy value of `bytes` goes now: on a path neither contested nor on a prior, alone or where there is
   *  room; else alone, or within two round trips' worth of room once its pace let the last go, so newer values wait here,
   *  where they can take its place, rather than behind it on the path. One that goes holds the pace for its time at the
   *  round's gain on the capacity (`GAIN_CYCLE`); while less than a round trip's worth is in flight, the pace yields but
   *  to drain a queue, so the path is kept full. */
  takesLossy(bytes: number, now: number): boolean {
    const { flight } = this
    if (!this.measured || !Number.isFinite(this.baseRtt) || (this.state === 'calm' && !this.onPrior))
      return flight === 0 || this.room() > 0 ? this.sendsLossy() : this.holdsLossy()
    const { cadence } = this
    while (now - this.cycleAt >= cadence) {
      this.cycleAt += cadence
      this.nextRound()
    }
    const gain = this.onPrior ? LOSSY_GAIN : (GAIN_CYCLE[this.cycle] as number)
    const rate = this.capacity * (gain < 1 && this.queued === 0 ? 1 : gain)
    // Its last ms holds no value: a timer may wake that early, and the wait the value then asks for is 0.
    const ahead = now < this.lossyAt - CLOCK_MS
    const paced = ahead && (gain < 1 || flight >= this.capacity * this.baseRtt)
    // Two round trips' worth, and what goes while the receipts of a cadence gather.
    const allowance = this.capacity * (2 * this.baseRtt + cadence + this.feedbackGap)
    if (flight > 0 && (paced || allowance <= flight)) return this.holdsLossy()
    // One that goes ahead of the pace, on an empty path or one not yet full, owes it nothing: the pace runs on from now.
    this.lossyAt = (ahead ? now : Math.max(this.lossyAt, now)) + bytes / rate
    return this.sendsLossy()
  }

  private sendsLossy(): true {
    this.lossyWent = true
    return true
  }

  /** In ms, how long until the pace ends, 0 once it has: the next lossy value may go a clock's span before. */
  lossyWaitMs(now: number): number {
    return Math.max(0, this.lossyAt - now)
  }

  /** A lossy value waits: the round's rate is the path's, and once measured, the path is contested. */
  private holdsLossy(): false {
    this.held = true
    this.probeHeld = true
    if (this.measured) this.contend()
    return false
  }

  /** Whether lossy values of `bytes`, the oldest waiting since `oldestAt`, fall behind the path, so a newer one takes
   *  their place: the oldest waited past a round trip, its feedback's gap and the slack, or the path carries them in no
   *  less than the slack (plus the feedback's gap while no queue stands, so batched receipts don't look like a stall). */
  fallsBehind(bytes: number, oldestAt: number, now: number): boolean {
    const { round, feedbackGap } = this
    if (now - oldestAt > round + feedbackGap + LOSSY_CONFIRM_SLACK_MS) return true
    const budget = this.queued > 0 ? LOSSY_CONFIRM_SLACK_MS : feedbackGap + LOSSY_CONFIRM_SLACK_MS
    return this.measured && bytes / this.capacity >= budget
  }
}

/** The least of the values of the last `LOSSY_RTT_WINDOW_MS`. */
class RecentLeast {
  /** The values of the window that no later one undercuts, least first. */
  private readonly values: { value: number; at: number }[] = []

  get least(): number {
    return this.values[0]?.value ?? Number.POSITIVE_INFINITY
  }

  add(value: number, at: number): void {
    while ((this.values[0]?.at ?? at) < at - LOSSY_RTT_WINDOW_MS) this.values.shift()
    while ((this.values.at(-1)?.value ?? Number.NEGATIVE_INFINITY) >= value) this.values.pop()
    this.values.push({ value, at })
  }
}

/** The channels whose credit ran out on a wire, and on which axes: one RECEIPT_REQ says so for all of them as this
 *  task ends, with the path's round, which tells their receivers how fast a window of theirs was read. */
class Demands {
  private readonly path: PathEstimate
  private readonly send: (frame: Uint8Array<ArrayBuffer>) => void
  private readonly axes = new Map<number, number>()

  constructor(path: PathEstimate, send: (frame: Uint8Array<ArrayBuffer>) => void) {
    this.path = path
    this.send = send
  }

  /** Channel `ix`'s credit ran out on `axes`. */
  add(ix: number, axes: number): void {
    if (this.axes.size === 0) queueMicrotask(this.sendAll)
    this.axes.set(ix, (this.axes.get(ix) ?? 0) | axes)
  }

  private readonly sendAll = (): void => {
    const rows = [...this.axes].map(([ix, axes]) => ({ ix, axes }))
    this.axes.clear()
    this.send(this.path.mark(performance.now(), { roundUs: this.path.roundUs, rows }))
  }
}

/** Sends the RECEIPTs of a wire's ingress, and reads its channels' grants. */
interface IngressOwner {
  /** Sends `frame` now, owed at `urgency`: a receipt that only rides goes as a message's rider (`riderIfChanged`). */
  sendReceipt(frame: Uint8Array<ArrayBuffer>, urgency: Exclude<Urgency, 'acknowledgement'>): void
}

const URGENCY_RANK: Record<Urgency, number> = { acknowledgement: 0, 'flow-control': 1, 'urgent-flow-control': 2 }

/** A read at its arrival: which one, and when. */
type Read = { n: number; at: number }

/** One direction of a wire as its receiver reads it: the bytes read, when its marks arrived, and the grants its
 *  channels owe the sender. Its RECEIPTs carry all three. */
class Ingress {
  private readonly owner: IngressOwner
  /** The bytes read that count (`countsFrontier`). */
  private frontier = 0
  private read: Read = { n: 0, at: 0 }
  /** The newest mark that arrived since the last receipt, and an earlier one read apart from it. */
  private latest: { mark: number; read: Read } | null = null
  private prior: { mark: number; read: Read } | null = null
  /** The newest riding mark: the sender's ms as it went, when it was read, and how far it spread out past the one before,
   *  in slacks. */
  private riding: { sentMs: number; at: number; spread: number } | null = null
  /** The channels whose grant the next receipt carries, by ix. */
  private readonly rows = new Map<number, () => GrantRow>()
  /** The most urgent receipt owed, null for none. */
  private owed: Urgency | null = null
  /** A receipt owed past riding goes as this task ends. */
  private sending = false

  constructor(owner: IngressOwner) {
    this.owner = owner
  }

  /** A physical read at `at`: a WebSocket message, or a chunk of an event stream or a POST; its records share its time. */
  arrived(at: number): void {
    this.read = { n: this.read.n + 1, at }
  }

  /** A record of `units` that counts was read. */
  counted(units: number): void {
    this.frontier += units
  }

  /** A RECEIPT_REQ was read: a receipt goes as this task ends, urgent where its sender waits on it (`demand`). One that
   *  rides goes with whatever this side sends next, but as an alarm: where riding marks arrived later after each other
   *  than they were sent, past the slack twice in a row or three times it once, a queue is forming that their sender
   *  can't see. */
  marked({ mark, demand, sentMs }: ReceiptReq): void {
    if (this.latest !== null && this.latest.read.n !== this.read.n) this.prior = this.latest
    this.latest = { mark, read: this.read }
    if (sentMs === null) return this.owe(demand === null ? 'flow-control' : 'urgent-flow-control')
    const last = this.riding
    const { at } = this.read
    const sentIn = last === null ? 0 : (sentMs - last.sentMs) | 0
    // A pair out of order, or across an idle, times nothing.
    const timed = last !== null && sentIn > 0 && sentIn <= LOSSY_RTT_WINDOW_MS
    const spread = timed ? (at - last.at - sentIn) / Math.max(SPREAD_SLACK_MS, sentIn / 8) : 0
    this.riding = { sentMs, at, spread }
    const alarms = spread > 3 || (spread > 1 && last !== null && last.spread > 1)
    this.owe(alarms ? 'flow-control' : 'acknowledgement')
  }

  /** Channel `ix` owes the sender its grant, which `row` reads as the receipt goes. */
  grant(ix: number, row: () => GrantRow, urgency: Urgency): void {
    this.rows.set(ix, row)
    this.owe(urgency)
  }

  /** The channel `ix` left the wire: it owes nothing on it. */
  forget(ix: number): void {
    this.rows.delete(ix)
  }

  /** What is owed goes in one receipt, as urgent as the most urgent of it: as this task ends, or where it only rides,
   *  in the next message this side forms. */
  private owe(urgency: Urgency): void {
    if (this.owed !== null && URGENCY_RANK[urgency] <= URGENCY_RANK[this.owed]) return
    this.owed = urgency
    if (urgency === 'acknowledgement' || this.sending) return
    this.sending = true
    queueMicrotask(this.sendOwed)
  }

  private readonly sendOwed = (): void => {
    this.sending = false
    const urgency = this.owed
    // A message formed meanwhile took what was owed as its rider.
    if (urgency === null || urgency === 'acknowledgement') return
    this.owner.sendReceipt(this.take(), urgency)
  }

  /** The receipt owed, built as a message forms so that it rides it, or null where nothing is owed. */
  riderIfChanged(): Uint8Array<ArrayBuffer> | null {
    return this.owed === null ? null : this.take()
  }

  /** The receipt owed, as it goes now. */
  private take(): Uint8Array<ArrayBuffer> {
    const now = performance.now()
    const { latest, prior } = this
    const timing =
      latest === null
        ? null
        : {
            mark: latest.mark,
            arrivedMs: Math.floor(latest.read.at) >>> 0,
            writtenMs: Math.floor(now) >>> 0,
            span: prior === null || prior.read.n === latest.read.n ? null : spanOf(prior, latest),
          }
    if (latest !== null) this.prior = latest
    this.latest = null
    const rows: GrantRow[] = []
    for (const row of this.rows.values()) rows.push(row())
    this.rows.clear()
    this.owed = null
    return encode.receipt({ frontier: this.frontier >>> 0, timing, rows })
  }
}

/** The µs between two marks' reads, as a receipt's span says it. */
function spanOf(prior: { mark: number; read: Read }, latest: { read: Read }): { mark: number; us: number } {
  return { mark: prior.mark, us: Math.min(0xffffffff, Math.round((latest.read.at - prior.read.at) * 1000)) }
}
