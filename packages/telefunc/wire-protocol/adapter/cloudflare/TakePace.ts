export { TakePace }

import { assert } from '../../../utils/assert.js'
import { RecentLeast } from '../../flowControl/RecentLeast.js'

/** In ms, at least how much later than its round a take may be answered before the carrier counts as behind. */
const LATE_MS = 150

type Sent = { at: number; behind: boolean; sole: boolean }

/** The takes of one carrier in flight. They go freely while the peer answers them in time. Once one is late, the
 *  carrier is behind: one goes only while fewer are in flight than the peer answers in a round, or, once a late span,
 *  one more while the last was answered in time and none is late, until the peer answers one with none held back since
 *  its last answer. */
class TakePace {
  /** The least time the peer took to answer a take that waited on none of ours: sent while the carrier wasn't behind,
   *  or alone. */
  private readonly round = new RecentLeast()
  private readonly flight = new Map<object, Sent>()
  /** When the peer answered, over the last late span. */
  private readonly answers: number[] = []
  private behind = false
  /** Whether a take was held back since the peer last answered one. */
  private held = false
  /** Whether the peer answered the last take in time. */
  private onTime = true
  private probedAt = -Infinity

  /** Whether a take may go now. */
  takes(now: number): boolean {
    const oldest = this.flight.values().next().value
    if (oldest === undefined) return true
    // A carrier behind keeps the round it learned in time; one that isn't forgets a round older than its window.
    const round = this.behind ? this.round.least : this.round.leastAt(now)
    const late = this.late(round)
    this.behind ||= now - oldest.at > late
    if (!this.behind) return true
    this.forgetAnswers(now, late)
    const allowance = Math.max(1, (this.answers.length * round) / late)
    if (this.flight.size < allowance) return true
    const probes = this.onTime && now - oldest.at <= late && now - this.probedAt >= late
    if (probes && this.flight.size < Math.ceil(allowance) + 1) {
      this.probedAt = now
      return true
    }
    this.held = true
    return false
  }

  sent(take: object, now: number): void {
    this.flight.set(take, { at: now, behind: this.behind, sole: this.flight.size === 0 })
  }

  answered(take: object, now: number): void {
    const sent = this.remove(take)
    if (!sent.behind || sent.sole) this.round.add(now - sent.at, now)
    this.answers.push(now)
    const late = this.late(this.round.least)
    this.forgetAnswers(now, late)
    this.onTime = now - sent.at <= late
    if (!this.held) this.behind = false
    this.held = false
  }

  failed(take: object): void {
    this.remove(take)
  }

  private remove(take: object): Sent {
    const sent = this.flight.get(take)
    assert(sent !== undefined)
    this.flight.delete(take)
    return sent
  }

  /** In ms, how long a take may go unanswered before the carrier counts as behind: unmeasured, never. */
  private late(round: number): number {
    return round + Math.max(LATE_MS, round / 4)
  }

  private forgetAnswers(now: number, late: number): void {
    while ((this.answers[0] ?? now) < now - late) this.answers.shift()
  }
}
