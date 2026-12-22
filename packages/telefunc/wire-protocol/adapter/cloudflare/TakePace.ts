export { TakePace }

import { assert } from '../../../utils/assert.js'
import { RecentLeast } from '../../flowControl/RecentLeast.js'

/** In ms, at least how much later than its round a take may be answered before the
 *  carrier counts as behind. */
const LATE_MS = 150

type Take = { readonly frames: readonly unknown[] }
/** `sampleRound`: whether its answer shows the round, as none of ours kept it waiting. */
type Sent = { at: number; sampleRound: boolean }

/** Paces one carrier's takes. While the peer answers in time, takes go freely. Once one
 *  is late, the carrier is behind, and a take goes only while fewer frames are in flight
 *  than the peer serves in a round, or, at most once per late span, as a probe beside a
 *  single take sent in an earlier millisecond. It stops being behind once the peer
 *  answers its last take with none held back since the answer before. */
class TakePace {
  /** The least time the peer took to answer a take that waited on none of ours: sent
   *  while the carrier wasn't behind, or alone. */
  private readonly round = new RecentLeast()
  /** In ms, the least time between two answers of the peer in different milliseconds, per
   *  frame of the later one. */
  private readonly serve = new RecentLeast()
  private readonly flight = new Map<Take, Sent>()
  private behind = false
  /** Whether a take was held back since the peer last answered one. */
  private held = false
  /** Whether the peer answered the last take in time. */
  private onTime = true
  private probedAt = -Infinity
  private answeredAt = -Infinity

  /** Whether a take may go now. */
  takes(now: number): boolean {
    const oldest = this.flight.values().next().value
    if (oldest === undefined) return true
    // A carrier behind keeps the round it learned in time; one that isn't forgets a round
    // older than its window.
    if (!this.behind) this.round.slideTo(now)
    const round = this.round.least
    const late = this.late(round)
    const overdue = now - oldest.at > late
    if (overdue) {
      this.behind = true
      // The peer serves slower than its answers showed.
      this.serve.clear()
    }
    if (!this.behind) return true
    if (this.onTime && !overdue) {
      let frames = 0
      for (const take of this.flight.keys()) frames += take.frames.length
      this.serve.slideTo(now)
      if (frames < round / this.serve.least) return true
      // Two takes in flight that went in different milliseconds show how fast the peer serves.
      if (this.flight.size === 1 && now > oldest.at && now - this.probedAt >= late) {
        this.probedAt = now
        return true
      }
    }
    this.held = true
    return false
  }

  sent(take: Take, now: number): void {
    const sampleRound = !this.behind || this.flight.size === 0
    this.flight.set(take, { at: now, sampleRound })
  }

  answered(take: Take, now: number): void {
    const sent = this.remove(take)
    const rtt = now - sent.at
    if (sent.sampleRound) this.round.add(rtt, now)
    // Answers that come together, as workerd's output gate lets them go, don't show how
    // fast the peer serves.
    if (now > this.answeredAt) this.serve.add((now - this.answeredAt) / take.frames.length, now)
    this.answeredAt = now
    this.onTime = rtt <= this.late(this.round.least)
    if (this.flight.size === 0 && !this.held) this.behind = false
    this.held = false
  }

  failed(take: Take): void {
    this.remove(take)
  }

  private remove(take: Take): Sent {
    const sent = this.flight.get(take)
    assert(sent !== undefined)
    this.flight.delete(take)
    return sent
  }

  /** In ms, how long a take may go unanswered before the carrier counts as behind:
   *  unmeasured, never. */
  private late(round: number): number {
    return round + Math.max(LATE_MS, round / 4)
  }
}
