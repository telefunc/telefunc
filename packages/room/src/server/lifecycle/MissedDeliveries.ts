export { MissedDeliveries }

import { MemoryAccount } from 'telefunc/__internal'
import { assertIsNotBrowser } from '../../utils/assertIsNotBrowser.js'
import type { Replacement } from '../../shared/RoomModel.js'
import type { LeaveCause } from '../../shared/leaveCause.js'
assertIsNotBrowser()

/** What a view's lanes bring from the first that dropped on, until a roster read says who joined:
 *  the read after the cut, or where it fails the heartbeat's next. The messages go out in their
 *  order, each replacement before the first of the member that joined, and who left last. */
class MissedDeliveries {
  /** Who sent the messages held. */
  readonly senders = new Set<string>()
  /** By the member that joined. */
  readonly replacements = new Map<string, Replacement>()
  readonly leaves: { id: string; cause: LeaveCause }[] = []
  /** The questions to a run of the room's host that ended, by `ackId`. */
  readonly askedHost: string[] = []
  private readonly memory = new MemoryAccount()
  private readonly messages: { from: string | null; deliver: () => void }[] = []

  /** False where the process has no memory left for it. */
  hold(bytes: number, from: string | null, deliver: () => void): boolean {
    if (!this.memory.tryHold(bytes)) return false
    if (from !== null) this.senders.add(from)
    this.messages.push({ from, deliver })
    return true
  }

  deliver(replace: (replacement: Replacement) => void): void {
    this.memory.release()
    const untold = new Map<string | null, Replacement>(this.replacements)
    for (const { from, deliver } of this.messages) {
      const replacement = untold.get(from)
      untold.delete(from)
      if (replacement !== undefined) replace(replacement)
      deliver()
    }
    for (const replacement of untold.values()) replace(replacement)
  }

  drop(): void {
    this.memory.release()
  }
}
