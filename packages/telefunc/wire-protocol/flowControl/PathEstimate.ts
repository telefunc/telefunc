export { PathEstimate }
export type { Sizes }

import {
  LOSSY_CONFIRM_SLACK_MS,
  LOSSY_RTT_WINDOW_MS,
  RECONCILE_FLOOR_BYTES_PER_MS,
  WIRE_MARK_GAP_MS,
  WIRE_MARK_MIN_BYTES,
  WIRE_PIECE_MAX_BYTES,
  WIRE_PIECE_MIN_BYTES,
  WIRE_SEND_AHEAD_MIN_BYTES,
  WIRE_SEND_AHEAD_ROUND_TRIPS,
  WIRE_TURN_MS,
} from '../constants.js'
import { encode, type Demand, type Receipt } from '../wire/frame.js'
import { SEQ_SPAN } from '../wire/header.js'
import { assertProtocol } from '../wire/protocolViolation.js'

/** How a mark goes: a `prompt` that its receiver answers as it reads it, an `ask` of credit or
 *  room run out, which a sender waits on, or one that `ride`s whatever its receiver sends
 *  next. */
type MarkKind = 'prompt' | 'ask' | 'ride'
/** Snapshot for measuring delivery when this mark returns. `from`: where a room ask's busy run
 *  began, till a receipt reads it; null for any other mark. */
type Mark = {
  id: number
  end: number
  at: number
  busy: number
  held: boolean
  kind: MarkKind
  from: Start | null
  tookAt: number
  deliveredAt: number
  firstSentAt: number
}
/** What a sender saw of its path: no queue (`calm`), a push with no rate to bound it
 *  (`measuring`), or a queue, or a lossy value held for room (`contested`). */
type PathState = 'calm' | 'measuring' | 'contested'
/** Where among the bytes sent, and when, the passes since the last that ended with nothing waiting began. */
type Start = { sent: number; at: number }
/** How a sender cuts what it hands (`PathEstimate.sizes`). */
type Sizes = { piece: number; turn: number; whole: number }

/** How many marks a sender remembers: a receipt that names an older one times nothing. */
const MARKS_KEPT = 16
/** How many delivery rates the capacity keeps the fastest of. */
const BUSY_ROUNDS = 10
/** In ms, the least span a delivery rate or a round trip is taken over: a shorter one carried
 *  its bytes within it. */
const CLOCK_MS = 1
/** A forward leg this much past its least, or a quarter of the base round trip if more, is a queue where the arrivals
 *  between two marks fell this much further behind their sends. */
const QUEUE_SLACK_MS = 5
/** The gains on a contested path's lossy pace, a cadence each: past the capacity to probe for
 *  more, under it to drain the probe's queue, then at it. */
const LOSSY_GAIN = 1.25
const LOSSY_DRAIN_GAIN = 0.75
const GAIN_CYCLE = [LOSSY_GAIN, LOSSY_DRAIN_GAIN, 1, 1, 1, 1, 1, 1]
/** How many quiet rounds in a row, a cadence apart with no value held, bring a contested path
 *  back to calm. */
const QUIET_ROUNDS = 4

/** One direction of a wire as its sender knows it: what it handed, what the receiver said it read, the round trip of
 *  its marks and the rate the path carried between two of them while data kept coming. Its receiver dates arrivals
 *  and sends facts; it runs no estimate of its own for this direction. */
class PathEstimate {
  /** The bytes handed to the carrier that count (`countsFrontier`), and those the receiver said it read. */
  sent = 0
  took = 0
  /** What the receiver had read when a busy run last began. */
  private tookAtRunStart = 0
  /** Where and when the passes since the last that ended with nothing waiting began; null before their first bytes. */
  private from: Start | null = null
  private readonly marks: Mark[] = []
  private nextMark = 1
  private lastMarkAt = Number.NEGATIVE_INFINITY
  private markedUpTo = 0
  /** When bytes were last handed. */
  private lastSentAt = Number.NEGATIVE_INFINITY
  /** The busy run under way, by the first mark it sends: data handed with every mark answered
   *  and less than a mark's worth in flight, after a pass that ended with nothing waiting,
   *  starts the next, as does data after the path stood idle (`stoodIdle`). Two marks of one
   *  busy run bound a rate. */
  private busy = 1
  /** Data waited for a measured path's room since the last mark: the rate up to the next is the
   *  path's, not only what the sender had. */
  private held = false
  /** A lossy value went since the last mark: a mark may ride its bytes, for the receiver to
   *  time. */
  private lossyWent = false
  /** In bytes per ms, the fastest of the last `BUSY_ROUNDS` delivery rates sampled, or an ask's
   *  busy run's where faster, till the next sample (`time`); 0 until one measures it. A quiet
   *  path keeps it, as a prior once it stood idle (`onPrior`), which the next sample
   *  replaces. */
  private capacity = 0
  /** The last `BUSY_ROUNDS` delivery rates sampled since the path last stood idle, each with
   *  whether the path bound it. */
  private readonly rounds: { rate: number; pathBound: boolean }[] = []
  /** When a receipt last said more was read, and when the mark it timed went: a delivery rate
   *  spans from them. */
  private deliveredAt = 0
  private firstSentAt = 0
  /** The `sent` offset where the current busy run's delivery-rate measurement began. */
  private deliveredFrom = 0
  /** When the pace lets the next lossy value go. */
  private lossyAt = 0
  private state: PathState = 'calm'
  /** The quiet rounds in a row, and when the last began. */
  private quietRounds = 0
  private quietRoundAt = Number.NEGATIVE_INFINITY
  /** The capacity is a prior: kept across an idle past `LOSSY_RTT_WINDOW_MS`, till a receipt
   *  confirms or replaces it, lossy values go at its pace. */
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

  /** `feedbackFloor`: in ms, how far apart the receipts to its marks are expected: a flush
   *  throttle where a page's batch POSTs carry the marks or the receipts, else 0. It spaces the
   *  prompt marks, not the receipts. The carrier says it again as it changes
   *  (`setFeedbackFloor`). */
  constructor(private feedbackFloor = 0) {}

  /** The receipts to its marks are now expected `ms` apart (see the constructor). */
  setFeedbackFloor(ms: number): void {
    this.feedbackFloor = ms
  }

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

  /** Two consecutive queue observations reduce the working rate by a quarter. */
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
    const now = performance.now()
    // With every mark answered and less than a mark's worth in flight, which draws no receipt
    // of its own, after a pass that ended with nothing waiting, a busy run begins: the bytes
    // before it say nothing of it. So it does where the path stood idle, whatever went unmarked
    // before.
    const answered = this.from === null && this.markedUpTo <= this.took
    if ((answered && this.flight < WIRE_MARK_MIN_BYTES) || this.stoodIdle(now)) {
      if (this.quietSince(now) && this.measured && !this.onPrior) this.resume(now)
      else this.startRun(now)
    }
    this.from ??= { sent: this.sent, at: now }
    this.lastSentAt = now
    this.sent += units
  }

  /** A busy run begins at `now`: the next delivery rate spans from now, and counts only the
   *  bytes handed from now. */
  private startRun(now: number): void {
    this.busy = this.nextMark
    this.tookAtRunStart = this.took
    this.deliveredFrom = this.sent
    this.deliveredAt = now
    this.firstSentAt = now
  }

  /** Whether the path stood idle past `LOSSY_RTT_WINDOW_MS` at `now`: its last pass ended with
   *  nothing waiting and every mark answered, and since then nothing was handed and no receipt
   *  timed a mark. */
  private stoodIdle(now: number): boolean {
    const answered = this.from === null && this.markedUpTo <= this.took
    return answered && now - this.lastSentAt > LOSSY_RTT_WINDOW_MS && this.quietSince(now)
  }

  /** A pass over what waits ended, `blocked` where data waits for room or for its carrier to
   *  take it: the busy run goes on, however empty the path gets meanwhile. Otherwise the next
   *  bytes start a new one where every mark is answered and less than a mark's worth is in
   *  flight, or where the path stood idle, so that no rate takes in the idle. */
  rests(blocked: boolean): void {
    // Before a rate is measured, data waits on the send-ahead's own window: that says nothing
    // of the path.
    this.held ||= blocked && this.measured
    this.from = blocked ? (this.from ?? { sent: this.sent, at: performance.now() }) : null
  }

  /** `units` handed, that ended at `end`, never reach the carrier: the marks handed behind them stand that much nearer. */
  takenBack(units: number, end: number): void {
    this.sent -= units
    if (this.deliveredFrom >= end) this.deliveredFrom -= units
    if (this.markedUpTo >= end) this.markedUpTo -= units
    for (const mark of this.marks) {
      if (mark.end >= end) mark.end -= units
      if (mark.tookAt >= end) mark.tookAt -= units
    }
  }

  /** Handle blocked sends first, then due prompts, then riding marks. */
  takeDueMark(now: number, blocked: 'data' | 'lossy' | null): Uint8Array<ArrayBuffer> | null {
    if (blocked !== null) {
      if (this.flight === 0 || this.answering(blocked)) return null
      if (blocked === 'lossy') return this.mark(now)
      return this.mark(now, { roundUs: this.roundUs, rows: [] })
    }
    const unmarked = this.sent - this.markedUpTo
    if (unmarked === 0) return null
    const since = now - this.lastMarkAt
    if (since >= this.feedbackFloor && this.prompts(unmarked, since)) {
      // A push with no rate: its receipts measure the path.
      if (!this.measured && this.state === 'calm') this.enter('measuring', now)
      return this.mark(now)
    }
    if (!this.lossyWent) return null
    if (since < Math.max(this.round, LOSSY_CONFIRM_SLACK_MS / 2)) return null
    return this.ride(now)
  }

  /** Whether `unmarked` bytes, `since` ms after the last mark, call for a prompt mark
   *  (`takeDueMark`). */
  private prompts(unmarked: number, since: number): boolean {
    // Until a rate is measured, prompts wait for a mark's worth: fewer bytes measure no rate
    // where no queue stands.
    if (this.measured && this.state !== 'calm' && since >= this.cadence) return true
    if (unmarked < WIRE_MARK_MIN_BYTES) return false
    // A mark's worth behind the run's first, its receipt times the train between them, which no
    // round trip sits in.
    const secondOfRun = !this.measured && this.nextMark === this.busy + 1
    return secondOfRun || (since >= WIRE_MARK_GAP_MS && 2 * unmarked >= this.room() + this.flight)
  }

  /** Whether a mark as urgent as `blocked` calls for is unanswered: an ask where data waits and
   *  the receipts come by batch POST, else any mark that doesn't ride. */
  private answering(blocked: 'data' | 'lossy'): boolean {
    return this.marks.some(
      (mark) =>
        mark.end > this.took &&
        mark.kind !== 'ride' &&
        (blocked === 'lossy' || mark.kind === 'ask' || this.feedbackFloor === 0),
    )
  }

  /** A RECEIPT_REQ to hand now, at `now`, behind what was handed, with the `demand` of credit or room run out if any. */
  mark(now: number, demand: Demand | null = null): Uint8Array<ArrayBuffer> {
    if (demand === null) return encode.receiptReq(this.track(now, 'prompt'), null)
    // A room ask names no rows.
    let from: Start | null = null
    if (demand.rows.length === 0) from = this.from
    return encode.receiptReq(this.track(now, 'ask', from), demand)
  }

  /** Mark `id`'s RECEIPT_REQ never reached the receiver: no receipt answers it. */
  forget(id: number): void {
    const at = this.marks.findIndex((mark) => mark.id === id)
    if (at !== -1) this.marks.splice(at, 1)
  }

  /** A RECEIPT_REQ that rides, to hand now, at `now`: its receiver answers it with what it
   *  sends next, and times its arrival against the last one's for a queue. */
  private ride(now: number): Uint8Array<ArrayBuffer> {
    return encode.ridingReceiptReq(this.track(now, 'ride'), Math.floor(now) >>> 0)
  }

  /** Keeps a mark of `kind` handed at `now` behind what was handed, and returns its id. */
  private track(now: number, kind: MarkKind, from: Start | null = null): number {
    const id = this.nextMark
    this.nextMark = this.nextMark === 0xffffffff ? 1 : this.nextMark + 1
    const { deliveredAt, firstSentAt } = this
    const tookAt = Math.max(this.took, this.deliveredFrom)
    this.marks.push({
      id,
      end: this.sent,
      at: now,
      busy: this.busy,
      held: this.held,
      kind,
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

  /** Takes a RECEIPT that arrived at `at`. Returns whether it said more was read. */
  receipt({ frontier, timing }: Receipt, at: number): boolean {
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
    const spreads = arrivedIn - sentIn > QUEUE_SLACK_MS
    this.time(mark, timing.arrivedMs, timing.writtenMs, at, arrivedIn - sentIn)
    // The delivery rate: the train since the mark the receipt spans, over the longer of its
    // sends' span and its arrivals' span on the receiver's clock, which holds no round trip;
    // else what was read since the mark went, over the longer of the span its sends took and
    // the span its receipts took.
    let delivered: number
    let elapsed: number
    if (spanned) {
      delivered = mark.end - prior.end
      elapsed = Math.max(CLOCK_MS, sentIn, arrivedIn)
    } else {
      delivered = this.took - mark.tookAt
      elapsed = Math.max(CLOCK_MS, mark.at - mark.firstSentAt, at - mark.deliveredAt)
    }
    this.deliveredAt = at
    this.firstSentAt = mark.at
    // A round where nothing waited for room, no queue stood and the path didn't spread out
    // measured the sender.
    const pathBound = mark.held || this.queued > 0 || spreads
    if (delivered > 0) this.sampled(delivered, elapsed, pathBound)
    return newly > 0
  }

  /** A mark sent at `mark.at` arrived at `arrivedMs` and its receipt went at `writtenMs`, both
   *  of the peer's clock, and came back at `at`: `(a − s) − (w − r)` is the round trip without
   *  the peer's hold, which for a mark that rides is the wait for a message to ride, not a gap
   *  in its feedback. `lag`: in ms, how much further behind their sends the arrivals since the
   *  mark its receipt spans fell, 0 where it spans none. */
  private time(mark: Mark, arrivedMs: number, writtenMs: number, at: number, lag: number): void {
    const hold = (writtenMs - arrivedMs) >>> 0
    if (hold >= SEQ_SPAN / 2) return
    this.heardAt = at
    // Each leg on both clocks: its least is where nothing waited on it.
    const arrived = this.peerAt(arrivedMs)
    const forward = arrived - mark.at
    const back = at - (arrived + hold)
    this.forwardLeast.add(forward, at)
    // The spanned mark's own leg too: the first of a busy run rides its first bytes, onto a
    // path with less than a mark's worth in flight.
    this.forwardLeast.add(forward - lag, at)
    this.backLeast.add(back, at)
    // The forward leg and the least way back: a receipt that waited on its way says nothing of the path's.
    const rtt = Math.max(CLOCK_MS, forward + this.backLeast.least)
    const excess = forward - this.forwardLeast.least
    const slack = Math.max(QUEUE_SLACK_MS, this.baseRtt / 4)
    // A late forward leg is a queue where the arrivals spread out, else the reader's own delay, which receipts take.
    const queues = excess > slack && lag > QUEUE_SLACK_MS
    this.queued = queues ? this.queued + 1 : 0
    this.onPrior = false
    if (queues) this.contend(at)
    else this.quiet(mark, at)
    const behind = back - this.backLeast.least
    let late = behind
    // A riding mark's hold is its wait for a message to ride, not a feedback gap.
    if (mark.kind !== 'ride') late += hold
    if (!queues) late += excess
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

  /** A queue stood, or a lossy value waited for room: lossy values go at the path's pace from
   *  now, first draining. */
  private contend(now: number): void {
    this.quietRounds = 0
    if (this.state === 'contested') return
    this.enter('contested', now)
    this.cycle = 1
  }

  /** The path enters a state whose receipts time it a cadence apart: its gain cycle's round
   *  begins at `now`. */
  private enter(state: 'measuring' | 'contested', now: number): void {
    this.state = state
    this.cycleAt = now
  }

  /** The path stood idle past `LOSSY_RTT_WINDOW_MS` and data comes again at `now`: a busy run
   *  begins, its capacity is a prior, at whose pace lossy values go, its probe's first round
   *  under way. Its rounds say nothing of the path now, which may have changed: no lossy value
   *  falls behind by its time on the path till a new round the path bound measures it. */
  private resume(now: number): void {
    this.startRun(now)
    this.rounds.length = 0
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

  /** Only the first elapsed round has feedback that can extend the probe. */
  private moveCycle(now: number): void {
    const { cadence } = this
    const rounds = Math.floor((now - this.cycleAt) / cadence)
    if (rounds <= 0) return
    this.cycleAt += rounds * cadence
    const probeGained = this.probeHeld || this.capacity > this.probeStartCap
    const climbs = this.cycle === 0 && this.queued === 0 && probeGained
    let cycle = rounds - 1
    if (!climbs) cycle += this.cycle + 1
    if (climbs || cycle >= GAIN_CYCLE.length) this.probe()
    this.cycle = cycle % GAIN_CYCLE.length
  }

  /** A receipt at `at` of `mark` saw no queue: a cadence apart from the last, one more quiet
   *  round, but on a contested path where a lossy value was held. `QUIET_ROUNDS` of them bring
   *  a contested path back to calm, and two a measuring one that measured its rate. */
  private quiet(mark: Mark, at: number): void {
    if (this.state === 'contested' && mark.held) {
      this.quietRounds = 0
      return
    }
    if (at - this.quietRoundAt < this.cadence) return
    this.quietRoundAt = at
    this.quietRounds++
    let rounds = 2
    if (this.state === 'contested') rounds = QUIET_ROUNDS
    if (this.state !== 'calm' && this.measured && this.quietRounds >= rounds) this.state = 'calm'
  }

  /** Whether no receipt timed a mark since `LOSSY_RTT_WINDOW_MS` before `now`. */
  private quietSince(now: number): boolean {
    return now - this.heardAt > LOSSY_RTT_WINDOW_MS
  }

  /** A receipt measured `delivered` bytes in `elapsed` ms, the path's rate where `pathBound`,
   *  else only what the sender had: that says only that the path carries at least it, and
   *  measures a path first only from a mark's worth, as a few bytes say little of it. The
   *  fastest of the last `BUSY_ROUNDS` stands. */
  private sampled(delivered: number, elapsed: number, pathBound: boolean): void {
    const rate = delivered / elapsed
    if (!pathBound) {
      if (rate < this.capacity) return
      if (this.capacity === 0 && delivered < WIRE_MARK_MIN_BYTES) return
    }
    this.rounds.push({ rate, pathBound })
    if (this.rounds.length > BUSY_ROUNDS) this.rounds.shift()
    this.capacity = Math.max(...this.rounds.map((round) => round.rate))
  }

  /** The bytes that may go now, two turns' worth at least: the rate is measured from what the
   *  room let go. */
  room(): number {
    const { flight } = this
    if (!this.measured || !Number.isFinite(this.baseRtt))
      return WIRE_SEND_AHEAD_MIN_BYTES + this.took - this.tookAtRunStart - flight
    const ahead = Math.max(WIRE_SEND_AHEAD_ROUND_TRIPS * (this.baseRtt + this.ackGap), 2 * WIRE_TURN_MS)
    return Math.max(WIRE_SEND_AHEAD_MIN_BYTES, this.rate * ahead) - flight
  }

  /** WebSocket controls use piece. Data uses turn for competing lanes and whole for the path's
   *  frame limit. */
  sizes(pingMs: number): Sizes {
    const floor = Math.floor((RECONCILE_FLOOR_BYTES_PER_MS * pingMs * 3) / 4)
    const piece = Math.max(WIRE_PIECE_MIN_BYTES, Math.min(WIRE_PIECE_MAX_BYTES, floor))
    if (!this.measured) return { piece, turn: piece, whole: piece }
    const turn = Math.max(WIRE_PIECE_MIN_BYTES, this.rate * WIRE_TURN_MS)
    const whole = Math.max(WIRE_PIECE_MIN_BYTES, Math.floor((this.rate * pingMs) / 2))
    return { piece: Math.min(piece, whole), turn, whole }
  }

  /** In ms, the base round trip, 0 before one is timed. */
  private get round(): number {
    const { baseRtt } = this
    if (!Number.isFinite(baseRtt)) return 0
    return baseRtt
  }

  /** In ms, how often a measuring or contested path's receipts time it, each a round of its
   *  gain cycle: a round trip, and no more often than a prompt mark goes. */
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

  /** Whether a lossy value of `bytes` goes at `now`: an empty path always starts one, and a
   *  paced path holds one once the pipe fills, or ahead of the pace while it drains. A value
   *  that goes commits its share of the pace; one held records the wait, which contests a
   *  measured path. */
  takesLossy(bytes: number, now: number): boolean {
    // After an idle, the path resumes before a value waits on it: bytes left unmarked before
    // the idle may fill its room.
    if (this.measured && !this.onPrior && this.stoodIdle(now)) this.resume(now)
    const { flight } = this
    if (!this.paces) {
      if (flight === 0 || this.room() > 0) return this.sendsLossy()
      return this.holdsLossy(now)
    }
    this.moveCycle(now)
    const { cadence } = this
    let gain = LOSSY_GAIN
    if (!this.onPrior) gain = GAIN_CYCLE[this.cycle] as number
    // A drain round with no queue to drain keeps the rate.
    let rate = this.rate * gain
    if (gain < 1 && this.queued === 0) rate = this.rate
    // Its last ms holds no value: a timer may wake that early, and the wait the value then asks for is 0.
    const ahead = now < this.lossyAt - CLOCK_MS
    const paced = ahead && (gain < 1 || flight >= this.capacity * this.baseRtt)
    // A round trip's worth at the round's pace, the capacity's at least, and what goes while
    // the receipts of a cadence gather: a probe held to the capacity's would be read back at
    // the capacity, and never raise it.
    const allowance = Math.max(rate, this.capacity) * (this.baseRtt + cadence + this.feedbackGap)
    if (flight > 0 && (paced || allowance <= flight)) return this.holdsLossy(now)
    // One that goes ahead of the pace, on an empty path or one not yet full, owes it nothing:
    // the pace runs on from now.
    let paceFrom = now
    if (!ahead) paceFrom = Math.max(this.lossyAt, now)
    this.lossyAt = paceFrom + bytes / rate
    return this.sendsLossy()
  }

  /** Whether lossy values go at the gain cycle's pace: a rate is measured, and the path isn't
   *  calm or runs on its prior. */
  private get paces(): boolean {
    return this.measured && Number.isFinite(this.baseRtt) && (this.state !== 'calm' || this.onPrior)
  }

  private sendsLossy(): true {
    this.lossyWent = true
    return true
  }

  /** In ms, how long until the pace ends, 0 once it has: the next lossy value may go a clock's span before. */
  lossyWaitMs(now: number): number {
    return Math.max(0, this.lossyAt - now)
  }

  /** A lossy value waits: once measured, the round's rate is the path's, and the path is
   *  contested. */
  private holdsLossy(now: number): false {
    this.probeHeld = true
    if (!this.measured) return false
    this.held = true
    this.contend(now)
    return false
  }

  /** Whether lossy values of `bytes`, the oldest waiting since `oldestAt`, fall behind the
   *  path, so a newer one takes their place: the path carries the last of them no sooner than a
   *  round trip, its feedback's gap and the slack after the oldest began to wait. Their time on
   *  the path counts once a round the path bound measured it since the path last stood idle:
   *  one only the sender bound says just that the path carries at least as much. */
  fallsBehind(bytes: number, oldestAt: number, now: number): boolean {
    let carried = 0
    if (this.rounds.some((round) => round.pathBound)) carried = bytes / this.capacity
    return now - oldestAt + carried > this.round + this.feedbackGap + LOSSY_CONFIRM_SLACK_MS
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
