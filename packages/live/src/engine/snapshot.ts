export { Snapshot }

import type { Change } from '../core/vocabulary.js'
import { enqueue } from '../feed/changeFeed.js'

/** What the statements of a transaction see, from its first one on: `missed`, the changes that reached its host since. */
class Snapshot {
  readonly takenAt = performance.now()
  readonly missed: Change[] = []
  /** The transaction ended. */
  readonly release: () => void

  constructor(release: () => void) {
    this.release = release
  }

  miss(changes: Change[]): void {
    enqueue(this.missed, changes)
  }
}
