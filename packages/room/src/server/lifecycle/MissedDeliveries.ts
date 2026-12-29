export { MissedDeliveries }

import { MemoryAccount } from 'telefunc/__internal'
import { assertIsNotBrowser } from '../../utils/assertIsNotBrowser.js'
import type { Replacement, Replacements } from '../../shared/RoomModel.js'
assertIsNotBrowser()

/** A message with the time at which the store took it, and who sent it. */
type MissedMessage = { time: number; from: string | null; deliver: () => void }

/** What a view's lanes bring from the first that dropped on, until a roster read says who came
 *  and went: the read after the cut, or where it fails the heartbeat's next. */
class MissedDeliveries {
  /** Who sent the messages held. */
  readonly senders = new Set<string>()
  /** Whether an event of who is in the room came, which only a roster read tells. */
  needsRosterRead = false
  /** The questions to a run of the room's host that ended, by `ackId`. */
  readonly askedHost: string[] = []
  private readonly memory = new MemoryAccount()
  private readonly messages: MissedMessage[] = []

  /** False where the process has no memory left for it. */
  hold(bytes: number, message: MissedMessage): boolean {
    if (!this.memory.tryHold(bytes)) return false
    if (message.from !== null) this.senders.add(message.from)
    this.messages.push(message)
    return true
  }

  /** All lanes' messages in the order the store took them. When someone was replaced isn't
   *  known: `replace` tells it before the first message of who joined. */
  deliver(replacements: Replacements, replace: (replacement: Replacement) => void): void {
    this.memory.release()
    const untold = new Map<string | null, Replacement>(replacements)
    // Who was replaced sent before who joined, also within a millisecond.
    const joined = new Set(untold.keys())
    this.messages.sort((a, b) => a.time - b.time || Number(joined.has(a.from)) - Number(joined.has(b.from)))
    for (const { from, deliver } of this.messages) {
      const replacement = untold.get(from)
      untold.delete(from)
      if (replacement !== undefined) replace(replacement)
      deliver()
    }
  }

  drop(): void {
    this.memory.release()
  }
}
