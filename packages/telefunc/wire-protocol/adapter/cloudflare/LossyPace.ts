export { LossyPace }

import { assert } from '../../../utils/assert.js'
import { RecentLeast } from '../../flowControl/RecentLeast.js'

/** In ms, at least how much later than its round a lossy frame may be answered before the line counts as behind. */
const LATE_MS = 150

type Sent = { at: number; behind: boolean }

/** The lossy frames of one line in flight. They go freely while the peer answers them in time. Once one is late, the
 *  line is behind: one goes only while fewer are in flight than the peer answers in a round, until the peer answers one
 *  with nothing waiting. */
class LossyPace {
  /** The least time the peer took to answer a frame sent while the line wasn't behind: the others waited on our own. */
  private readonly round = new RecentLeast()
  private readonly flight = new Map<object, Sent>()
  /** When the peer answered, over the last late span. */
  private readonly answers: number[] = []
  private behind = false

  /** Whether a lossy frame may go now. */
  takes(now: number): boolean {
    const oldest = this.flight.values().next().value
    if (oldest === undefined) return true
    // A round older than its window marks no burst behind; a line already behind keeps the round it learned in time.
    if (!this.behind) this.behind = now - oldest.at > this.late(this.round.leastAt(now))
    if (!this.behind) return true
    const late = this.late(this.round.least)
    this.forgetAnswers(now, late)
    return this.flight.size < Math.max(1, (this.answers.length * this.round.least) / late)
  }

  sent(frame: object, now: number): void {
    this.flight.set(frame, { at: now, behind: this.behind })
  }

  /** The peer answered `frame` while `waiting` frames wait on the line. */
  answered(frame: object, now: number, waiting: number): void {
    const sent = this.remove(frame)
    if (!sent.behind) this.round.add(now - sent.at, now)
    this.answers.push(now)
    this.forgetAnswers(now, this.late(this.round.least))
    if (waiting === 0) this.behind = false
  }

  failed(frame: object): void {
    this.remove(frame)
  }

  private remove(frame: object): Sent {
    const sent = this.flight.get(frame)
    assert(sent !== undefined)
    this.flight.delete(frame)
    return sent
  }

  /** In ms, how long a frame may go unanswered before the line counts as behind: unmeasured, never. */
  private late(round: number): number {
    return round + Math.max(LATE_MS, round / 4)
  }

  private forgetAnswers(now: number, late: number): void {
    while ((this.answers[0] ?? now) < now - late) this.answers.shift()
  }
}
