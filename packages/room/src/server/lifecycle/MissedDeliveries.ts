export { MissedDeliveries }

import { MemoryAccount } from 'telefunc/__internal'
import { assertIsNotBrowser } from '../../utils/assertIsNotBrowser.js'
assertIsNotBrowser()

/** What a view's lanes bring from the first that dropped on, in their order, until a roster read says who
 *  joined: the read after the cut, or where it fails the heartbeat's next. */
class MissedDeliveries {
  /** Who sent the frames held, which name them by id alone. */
  readonly senders = new Set<string>()
  private readonly memory = new MemoryAccount()
  private readonly deliveries: (() => void)[] = []

  /** False where the process has no memory left for it. */
  hold(bytes: number, deliver: () => void): boolean {
    if (!this.memory.tryHold(bytes)) return false
    this.deliveries.push(deliver)
    return true
  }

  deliver(): void {
    this.memory.release()
    for (const deliver of this.deliveries) deliver()
  }

  drop(): void {
    this.memory.release()
  }
}
