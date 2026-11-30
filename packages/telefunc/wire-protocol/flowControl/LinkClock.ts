export { LinkClock }

import {
  LOSSY_CONFIRM_SLACK_MS,
  LOSSY_DRAIN_GAIN,
  LOSSY_QUIET_BYTES,
  LOSSY_RTT_WINDOW_MS,
  LOSSY_STALL_UNMEASURED_MS,
  LOSSY_STARTUP_GAIN,
  LOSSY_WINDOW_GAIN,
  WIRE_PROBE_CLOCK_MS,
  WIRE_SEND_AHEAD_MIN_BYTES,
} from '../constants.js'
import type { Receipt } from '../wire/frame.js'
import { SEQ_SPAN } from '../wire/header.js'
import { DRAIN_SPAN_MS } from './DrainRate.js'
import { Fifo } from '../../utils/Fifo.js'
import { assert } from '../../utils/assert.js'
/** The least time a rate stays valid; it also lasts `RATE_ROUNDS` rounds of a round trip and a receipt's batching, so a
 *  link that slowed takes effect within them. */
const RATE_VALID_MS = 1000
const RATE_ROUNDS = 6

/** An ask handed to the socket: what had been handed with it, and when. */
type Ask = { end: number; handedAt: number }

/** A value valid until `at` plus a window, kept in a deque ordered so that its front is the least or the highest. */
type Dated = { value: number; at: number }

/** One direction of a wire, as its receipts measure it: where the receiver is, how fast it takes, and how long a byte
 *  takes to reach it with nothing ahead of it. Only `RECEIPT` frames move it, so the reliable sender's acknowledgements
 *  stay its own.
 *
 *  Sender times are this side's `performance.now()`; receiver times arrive as the low 32 bits of the receiver's clock,
 *  and each is taken as the value nearest to where the receiver's clock should be now, on an epoch set by the first
 *  receipt. Only differences of times on one clock, or a forward and a return time whose offsets cancel, are used. */
class LinkClock {
  private readonly ackGapMs: (baseRtt: number) => number
  private confirmed = 0
  /** The least round trip of an ask within `LOSSY_RTT_WINDOW_MS`, 0 before one; when it was measured. */
  private readonly rtts = new Fifo<Dated>()
  /** The least time from a receipt's writing to its arrival within `LOSSY_RTT_WINDOW_MS`. */
  private readonly backs = new Fifo<Dated>()
  /** The rates measured within their window; the highest is at the front, as `pushMost` keeps it. */
  private readonly rates = new Fifo<Dated>()
  /** The asks handed and not yet covered by a receipt, oldest first. */
  private readonly asks = new Fifo<Ask>()
  /** The receiver's clock and ours at its first receipt: the epoch its times unwrap on. */
  private epoch: { receiver: number; sender: number } | null = null
  /** Where the rate's current span starts, on the receiver's clock. */
  private spanFrom: { took: number; tookAt: number } | null = null
  /** Bytes up to here were committed while the sender had nothing to send: a span that starts at or before it measures
   *  the producer, not the link. */
  private busyFrom = 0
  private batching = false
  /** The newest queueing delay: a covered ask's round trip past `baseRtt`. */
  private q = 0
  /** How long, on the receiver's clock, its receipts have shown a queue since the last that showed none. */
  private queuedFor = 0
  private queuedSince: number | null = null
  /** When a receipt last showed no queue. */
  private quietAt = Number.NEGATIVE_INFINITY

  /** `ackGapMs` gives the longest from one receipt leaving its receiver to the next, given the least round trip. */
  constructor(ackGapMs: (baseRtt: number) => number) {
    this.ackGapMs = ackGapMs
  }

  /** Every byte the receiver confirmed taking. */
  get frontier(): number {
    return this.confirmed
  }

  /** Its link idles between batches, of its path's frames or of what the window lets go before a receipt: the rate
   *  measures the batching, not the link. */
  get idling(): boolean {
    return this.batching
  }

  /** The bytes up to `committed` were committed while the link idled: no rate spans them. */
  idleUntil(committed: number): void {
    this.busyFrom = committed
  }

  /** Whether its link idles between batches, as its path tells at a receipt. */
  batches(idling: boolean): void {
    this.batching = idling
  }

  /** The longest from one receipt leaving its receiver to the next. */
  get ackGap(): number {
    return this.ackGapMs(this.baseRtt)
  }

  /** The least round trip of an ask, 0 before one. */
  get baseRtt(): number {
    return this.rtts.peek()?.value ?? 0
  }

  /** The rate the receiver takes bytes at, in bytes per ms: the highest measured within its window, 0 before one is
   *  measured or once all expired. A span that waited on the sender reads low, so only the highest counts. */
  paceRate(now: number): number {
    expire(this.rates, now - this.rateValidMs())
    return this.rates.peek()?.value ?? 0
  }

  private rateValidMs(): number {
    return Math.max(RATE_VALID_MS, RATE_ROUNDS * (this.baseRtt + this.ackGap))
  }

  /** Whether the window leaves the link room: the newest round trip shows almost no queue. */
  get probing(): boolean {
    return this.q < this.leastQueue()
  }

  /** Whether receipts showed a queue for longer than a page that keeps up waits, on a link that doesn't idle. */
  get overloaded(): boolean {
    return !this.idling && this.queuedFor >= this.baseRtt + LOSSY_CONFIRM_SLACK_MS
  }

  /** Whether an ask is outstanding. */
  get asking(): boolean {
    return this.asks.length > 0
  }

  /** The bytes the newest outstanding ask covers, or with none, the frontier. */
  get askedTo(): number {
    return this.asks.last?.end ?? this.confirmed
  }

  /** When the receiver counts as stalled, given the oldest outstanding ask: `Infinity` with none. */
  stallAt(): number {
    const oldest = this.asks.peek()
    if (oldest === undefined) return Number.POSITIVE_INFINITY
    const baseRtt = this.baseRtt
    return (
      oldest.handedAt + (baseRtt === 0 ? LOSSY_STALL_UNMEASURED_MS : baseRtt + this.ackGap + LOSSY_CONFIRM_SLACK_MS)
    )
  }

  /** The most bytes past the frontier the sender may hold handed or reserved: the bandwidth-delay product with its
   *  gain, or before a rate and a round trip, the least any sender sends ahead. */
  cap(now: number): number {
    const rate = this.paceRate(now)
    const baseRtt = this.baseRtt
    if (rate === 0 || baseRtt === 0) return WIRE_SEND_AHEAD_MIN_BYTES
    return rate * (this.windowGain(now) * baseRtt + this.batchGain() * this.ackGap)
  }

  /** The gain on the bandwidth-delay product: below 1 once no receipt showed the queue empty for half of
   *  `LOSSY_RTT_WINDOW_MS`, so that it drains and a round trip measures the link before the least one expires. */
  private windowGain(now: number): number {
    return now - this.quietAt >= LOSSY_RTT_WINDOW_MS / 2 ? LOSSY_DRAIN_GAIN : LOSSY_WINDOW_GAIN
  }

  /** The gain on a receipt's batching: the most while the link idles between batches, some while it shows room. */
  private batchGain(): number {
    if (this.idling) return LOSSY_STARTUP_GAIN
    return this.probing ? LOSSY_WINDOW_GAIN : 1
  }

  /** An ask went to the socket at `handedAt`, `end` bytes handed with it. */
  asked(end: number, handedAt: number): void {
    this.asks.push({ end, handedAt })
  }

  /** What was handed past `transmitted` is taken back, to go again: the asks handed with it go unanswered. */
  unasked(transmitted: number): void {
    while (this.asks.length > 0 && this.asks.last!.end > transmitted) this.asks.pop()
  }

  /** The bytes the receiver took restart from `frontier`, on a new path, so what the old path measured goes. */
  restart(frontier: number, committed: number): void {
    this.confirmed = frontier
    this.busyFrom = committed
    this.batching = false
    this.epoch = this.spanFrom = this.queuedSince = null
    this.q = this.queuedFor = 0
    this.quietAt = Number.NEGATIVE_INFINITY
    this.rtts.clear()
    this.backs.clear()
    this.rates.clear()
    this.asks.clear()
  }

  /** Takes a receipt that arrived at `now`, `transmitted` bytes handed so far. False where it can't be one: it says
   *  more arrived than was sent. A receipt older than the frontier changes nothing, and one that covers no ask, or whose
   *  receiver wrote it before the times it reports, moves only the frontier. */
  receipt(receipt: Receipt, transmitted: number, now: number): boolean {
    // The largest count of bytes up to `transmitted` whose low 32 bits are `took`.
    const took = transmitted - mod(transmitted - receipt.took)
    if (took < 0 || took < transmitted - SEQ_SPAN / 2) return false
    if (took < this.confirmed) return true
    this.confirmed = took
    let covered: Ask | undefined
    for (let ask = this.asks.peek(); ask !== undefined && ask.end <= took; ask = this.asks.peek())
      covered = this.asks.shift()
    if (covered === undefined) return true
    this.epoch ??= { receiver: receipt.sentAtMs, sender: now }
    const sentAt = this.unwrap(receipt.sentAtMs, now)
    const tookAt = this.unwrap(receipt.tookAtMs, now)
    const askAt = this.unwrap(receipt.askAtMs, now)
    if (tookAt > sentAt || askAt > sentAt) return true
    pushLeast(this.backs, { value: now - sentAt, at: now }, now - LOSSY_RTT_WINDOW_MS)
    this.measureRate(took, tookAt, now)
    this.measureFirstRate(covered, askAt, took, tookAt, now)
    this.measureRoundTrip(covered, askAt, tookAt, now)
    return true
  }

  /** An ask's round trip is its forward time plus the least return time: a return that waited on a queue drops out. */
  private measureRoundTrip(ask: Ask, askAt: number, tookAt: number, now: number): void {
    // This receipt's own return time is in it.
    const least = this.backs.peek()
    assert(least !== undefined)
    // The receiver's times are whole milliseconds: a round trip shorter than one may read as none or less.
    const rtt = Math.max(WIRE_PROBE_CLOCK_MS, askAt - ask.handedAt + least.value)
    pushLeast(this.rtts, { value: rtt, at: now }, now - LOSSY_RTT_WINDOW_MS)
    this.q = Math.max(0, rtt - this.baseRtt)
    if (this.q < this.leastQueue()) {
      this.quietAt = now
      this.queuedSince = null
      this.queuedFor = 0
      return
    }
    if (this.queuedSince !== null) this.queuedFor += tookAt - this.queuedSince
    this.queuedSince = tookAt
  }

  /** Half the queue the window's gain leaves standing, and at least what the receiver's whole milliseconds blur: a
   *  round trip with less shows room. */
  private leastQueue(): number {
    return Math.max(2 * WIRE_PROBE_CLOCK_MS, ((LOSSY_WINDOW_GAIN - 1) / 2) * this.baseRtt)
  }

  /** A rate over at least `DRAIN_SPAN_MS` of the receiver's clock, from a span that starts after the newest idle and
   *  took more than control frames. */
  private measureRate(took: number, tookAt: number, now: number): void {
    const from = this.spanFrom
    if (from === null || from.took <= this.busyFrom) {
      this.spanFrom = { took, tookAt }
      return
    }
    const ms = tookAt - from.tookAt
    if (ms < DRAIN_SPAN_MS) return
    this.spanFrom = { took, tookAt }
    if (took - from.took <= LOSSY_QUIET_BYTES) return
    pushMost(this.rates, { value: (took - from.took) / ms, at: now }, now - this.rateValidMs())
  }

  /** Before any rate, the bytes the receiver took from a covered ask's arrival to the receipt's writing, both on its
   *  clock: a receiver that holds its receipts for a batch gives a rate at its first receipt. */
  private measureFirstRate(ask: Ask, askAt: number, took: number, tookAt: number, now: number): void {
    if (this.rates.length > 0 || ask.end <= this.busyFrom || tookAt - askAt < DRAIN_SPAN_MS) return
    if (took - ask.end <= LOSSY_QUIET_BYTES) return
    pushMost(this.rates, { value: (took - ask.end) / (tookAt - askAt), at: now }, now - this.rateValidMs())
    this.spanFrom = { took, tookAt }
  }

  /** The receiver's time `ms`, a u32, as the value nearest to where its clock should be at `now`. */
  private unwrap(ms: number, now: number): number {
    const { epoch } = this
    assert(epoch !== null)
    const expected = epoch.receiver + (now - epoch.sender)
    return ms + SEQ_SPAN * Math.round((expected - ms) / SEQ_SPAN)
  }
}

function mod(n: number): number {
  return ((n % SEQ_SPAN) + SEQ_SPAN) % SEQ_SPAN
}

/** Pushes `dated` onto a deque that keeps the least value of those dated after `since` at its front. */
function pushLeast(deque: Fifo<Dated>, dated: Dated, since: number): void {
  expire(deque, since)
  while (deque.length > 0 && deque.last!.value >= dated.value) deque.pop()
  deque.push(dated)
}

/** Pushes `dated` onto a deque that keeps the highest value of those dated after `since` at its front. */
function pushMost(deque: Fifo<Dated>, dated: Dated, since: number): void {
  expire(deque, since)
  while (deque.length > 0 && deque.last!.value <= dated.value) deque.pop()
  deque.push(dated)
}

function expire(deque: Fifo<Dated>, since: number): void {
  while (deque.length > 0 && deque.peek()!.at < since) deque.shift()
}
