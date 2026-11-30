export { LinkClock }

import {
  LOSSY_CONFIRM_SLACK_MS,
  LOSSY_RTT_WINDOW_MS,
  LOSSY_STALL_UNMEASURED_MS,
  LOSSY_WINDOW_GAIN,
  WIRE_SEND_AHEAD_MIN_BYTES,
} from '../constants.js'
import type { Receipt } from '../wire/frame.js'
import { DRAIN_SPAN_MS } from './DrainRate.js'
import { Fifo } from '../../utils/Fifo.js'

/** How many values a u32 on the wire tells apart: receipts carry the low 32 bits of bytes and of ms. */
const SPAN = 2 ** 32
/** The least time a rate stays valid; it also lasts `RATE_ROUNDS` round trips. */
const RATE_VALID_MS = 1000
const RATE_ROUNDS = 10

/** An ask handed to the socket: what had been handed with it, when, and whether it measures the round trip alone. */
type Ask = { end: number; handedAt: number; probe: boolean }

/** A value valid until `at` plus a window, kept in a deque whose values rise from front to back: its front is the least. */
type Dated = { value: number; at: number }

/** One direction of a wire, as its receipts measure it: where the receiver is, how fast it takes, and how long a byte
 *  takes to reach it with nothing ahead of it. Only `RECEIPT` frames move it, so the reliable sender's acknowledgements
 *  stay its own.
 *
 *  Sender times are this side's `performance.now()`; receiver times arrive as the low 32 bits of the receiver's clock,
 *  and each is taken as the value nearest to where the receiver's clock should be now, on an epoch set by the first
 *  receipt. Only differences of times on one clock, or a forward and a return time whose offsets cancel, are used. */
class LinkClock {
  /** Every byte the receiver confirmed taking. */
  frontier = 0
  /** The least round trip of a probe within `LOSSY_RTT_WINDOW_MS`, 0 before one; when it was measured. */
  private readonly rtts = new Fifo<Dated>()
  /** The least time from a receipt's writing to its arrival within `LOSSY_RTT_WINDOW_MS`. */
  private readonly backs = new Fifo<Dated>()
  /** The rates measured since the newest rate below the ones before it. */
  private readonly rates = new Fifo<Dated>()
  /** The asks handed and not yet covered by a receipt, oldest first. */
  private readonly asks = new Fifo<Ask>()
  /** The receiver's clock and ours at its first receipt: the epoch its times unwrap on. */
  private epoch: { receiver: number; sender: number } | null = null
  /** Where the rate's current span starts, on the receiver's clock. */
  private spanFrom: { took: number; tookAt: number } | null = null
  /** Bytes up to here were committed while the sender had nothing to send: a span that starts at or before it measures
   *  the producer, not the link. */
  busyFrom = 0
  /** The newest queueing delay: a covered ask's round trip past `baseRtt`. */
  private q = 0
  /** How long, on the receiver's clock, its receipts have shown a queue since the last that showed none. */
  private queuedFor = 0
  private queuedSince: number | null = null

  /** The least round trip of a probe, 0 before one. */
  get baseRtt(): number {
    return this.rtts.peek()?.value ?? 0
  }

  /** When the current `baseRtt` was measured. */
  get baseRttAt(): number {
    return this.rtts.peek()?.at ?? Number.NEGATIVE_INFINITY
  }

  /** The rate the receiver takes bytes at, in bytes per ms: 0 before one is measured, or once all expired. */
  paceRate(now: number): number {
    const valid = Math.max(RATE_VALID_MS, RATE_ROUNDS * this.baseRtt)
    expire(this.rates, now - valid)
    return this.rates.last?.value ?? 0
  }

  /** Whether the window leaves the link room: the newest round trip shows almost no queue. */
  get probing(): boolean {
    return this.q < this.leastQueue()
  }

  /** Whether receipts showed a queue for longer than a page that keeps up waits. */
  get overloaded(): boolean {
    return this.queuedFor >= this.baseRtt + LOSSY_CONFIRM_SLACK_MS
  }

  /** Whether an ask is outstanding. */
  get asking(): boolean {
    return this.asks.length > 0
  }

  /** Whether the outstanding ask is a probe: no other ask goes until it is answered. */
  get probeOutstanding(): boolean {
    return this.asks.peek()?.probe === true
  }

  /** When the receiver counts as stalled, given the oldest outstanding ask: `Infinity` with none. */
  stallAt(ackGap: number): number {
    const oldest = this.asks.peek()
    if (oldest === undefined) return Number.POSITIVE_INFINITY
    const baseRtt = this.baseRtt
    return oldest.handedAt + (baseRtt === 0 ? LOSSY_STALL_UNMEASURED_MS : baseRtt + ackGap + LOSSY_CONFIRM_SLACK_MS)
  }

  /** The most bytes past the frontier the sender may hold handed or reserved: the bandwidth-delay product with its
   *  gain, or before a rate and a round trip, the least any sender sends ahead. */
  cap(now: number, ackGap: number): number {
    const rate = this.paceRate(now)
    const baseRtt = this.baseRtt
    if (rate === 0 || baseRtt === 0) return WIRE_SEND_AHEAD_MIN_BYTES
    return rate * (LOSSY_WINDOW_GAIN * baseRtt + (this.probing ? LOSSY_WINDOW_GAIN : 1) * ackGap)
  }

  /** An ask went to the socket at `handedAt`, `end` bytes handed with it. */
  asked(end: number, handedAt: number, probe: boolean): void {
    this.asks.push({ end, handedAt, probe })
  }

  /** The bytes the receiver took restart from `frontier`, on a new path, so what the old path measured goes. */
  restart(frontier: number, committed: number): void {
    this.frontier = frontier
    this.busyFrom = committed
    this.epoch = this.spanFrom = this.queuedSince = null
    this.q = this.queuedFor = 0
    this.rtts.clear()
    this.backs.clear()
    this.rates.clear()
    this.asks.clear()
  }

  /** Takes a receipt that arrived at `now`, `transmitted` bytes handed so far. False where it can't be one: it says
   *  more arrived than was sent. A receipt older than the frontier changes nothing. */
  receipt(receipt: Receipt, transmitted: number, now: number): boolean {
    // The largest count of bytes up to `transmitted` whose low 32 bits are `took`.
    const took = transmitted - mod(transmitted - receipt.took)
    if (took < transmitted - SPAN / 2) return false
    if (took < this.frontier) return true
    this.epoch ??= { receiver: receipt.sentAtMs, sender: now }
    const tookAt = this.unwrap(receipt.tookAtMs, now)
    const back = now - this.unwrap(receipt.sentAtMs, now)
    pushLeast(this.backs, { value: back, at: now }, now - LOSSY_RTT_WINDOW_MS)
    this.frontier = took
    this.measureRate(took, tookAt, now)
    let covered: Ask | undefined
    for (let ask = this.asks.peek(); ask !== undefined && ask.end <= took; ask = this.asks.peek())
      covered = this.asks.shift()
    if (covered !== undefined) this.measureRoundTrip(covered, this.unwrap(receipt.askAtMs, now), tookAt, now)
    return true
  }

  /** A probe's round trip is its forward time plus the least return time: a return that waited on a queue drops out. */
  private measureRoundTrip(ask: Ask, askAt: number, tookAt: number, now: number): void {
    const least = this.backs.peek()
    if (least === undefined) return
    const rtt = askAt - ask.handedAt + least.value
    if (ask.probe) pushLeast(this.rtts, { value: rtt, at: now }, now - LOSSY_RTT_WINDOW_MS)
    this.q = Math.max(0, rtt - this.baseRtt)
    if (this.q < this.leastQueue()) {
      this.queuedSince = null
      this.queuedFor = 0
      return
    }
    if (this.queuedSince !== null) this.queuedFor += tookAt - this.queuedSince
    this.queuedSince = tookAt
  }

  /** Half the queue the window's gain leaves standing: a round trip with less shows room. */
  private leastQueue(): number {
    return ((LOSSY_WINDOW_GAIN - 1) / 2) * this.baseRtt
  }

  /** A rate over at least `DRAIN_SPAN_MS` of the receiver's clock, from a span that starts after the newest idle. A rate
   *  below the ones before it replaces them: a link that slowed takes effect at once. */
  private measureRate(took: number, tookAt: number, now: number): void {
    const from = this.spanFrom
    if (from === null || from.took <= this.busyFrom) {
      this.spanFrom = { took, tookAt }
      return
    }
    const ms = tookAt - from.tookAt
    if (ms < DRAIN_SPAN_MS) return
    const rate = (took - from.took) / ms
    this.spanFrom = { took, tookAt }
    const newest = this.rates.last
    if (newest !== undefined && rate < newest.value) this.rates.clear()
    this.rates.push({ value: rate, at: now })
  }

  /** The receiver's time `ms`, a u32, as the value nearest to where its clock should be at `now`. */
  private unwrap(ms: number, now: number): number {
    const { epoch } = this
    if (epoch === null) return ms
    const expected = epoch.receiver + (now - epoch.sender)
    return ms + SPAN * Math.round((expected - ms) / SPAN)
  }
}

function mod(n: number): number {
  return ((n % SPAN) + SPAN) % SPAN
}

/** Pushes `dated` onto a deque that keeps the least value of those dated after `since` at its front. */
function pushLeast(deque: Fifo<Dated>, dated: Dated, since: number): void {
  expire(deque, since)
  while (deque.length > 0 && deque.last!.value >= dated.value) deque.pop()
  deque.push(dated)
}

function expire(deque: Fifo<Dated>, since: number): void {
  while (deque.length > 0 && deque.peek()!.at < since) deque.shift()
}
