export { Growth }

import { PRECISION_BUDGET } from '../../core/vocabulary.js'

/** The fewest counts a tally may grow to before it re-anchors. */
const MIN_MAX_COUNTS = 1_000

/** Bounds how many counts a tally keeps, as none is surely 0 (`Range`): past the bound, the read is refetched once. */
class Growth {
  private counts = 0
  private max = Number.POSITIVE_INFINITY

  add(): void {
    this.counts++
  }

  /** The counts so far are those the counts query gave. */
  start(): void {
    this.max = Math.max(MIN_MAX_COUNTS, Math.min(2 * this.counts, PRECISION_BUDGET))
  }

  get isOver(): boolean {
    return this.counts > this.max
  }
}
