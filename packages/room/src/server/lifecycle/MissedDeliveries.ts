export { MissedDeliveries }

import { Fifo, MemoryAccount, Outage } from 'telefunc/__internal'
import { assert } from '../../utils/assert.js'
import { assertIsNotBrowser } from '../../utils/assertIsNotBrowser.js'
import type { Replacement, Replacements } from '../../shared/RoomModel.js'
import type { LaneSubscription } from '../lanes/LaneSubscription.js'
assertIsNotBrowser()

/** A message with the time at which the store took it, and who sent it. */
type MissedMessage = { time: number; from: string | null; deliver: () => void }

/** What a view's lanes bring from the first that dropped on, until a roster read says who came
 *  and went: the read after the cut, or where it fails the heartbeat's next. */
class MissedDeliveries {
  /** Who sent the messages held. */
  readonly senders = new Set<string>()
  /** How often the read they wait for is tried. */
  readonly outage = new Outage()
  /** Whether an event of who is in the room came, which only a roster read tells. */
  needsRosterRead = false
  /** The questions to a run of the room's host that ended, by `ackId`. */
  readonly askedHost: string[] = []
  private readonly memory = new MemoryAccount()
  private readonly lanes = new Map<LaneSubscription, Fifo<MissedMessage>>()

  /** False where the process has no memory left for it. */
  hold(bytes: number, lane: LaneSubscription, message: MissedMessage): boolean {
    if (!this.memory.tryHold(bytes)) return false
    if (message.from !== null) this.senders.add(message.from)
    const messages = this.lanes.get(lane) ?? new Fifo<MissedMessage>()
    messages.push(message)
    this.lanes.set(lane, messages)
    return true
  }

  /** Every message, once. When someone was replaced isn't known: `replace` tells it before the
   *  first message of who joined. */
  deliver(replace: (replacement: Replacement) => void, replacements?: Replacements): void {
    this.memory.release()
    for (const { from, deliver } of this.inOrder(replacements)) {
      if (from !== null) {
        const replacement = replacements?.get(from)
        if (replacement !== undefined) replace(replacement)
        replacements?.delete(from)
      }
      deliver()
    }
  }

  /** Each lane's messages in its own order, and of all lanes' next ones the one the store took
   *  first. Who was replaced sent before who joined, also within a millisecond: a message of the
   *  latter waits for theirs. */
  private *inOrder(replacements?: Replacements): Generator<MissedMessage> {
    const waiting = new Map<string | null, number>()
    for (const messages of this.lanes.values()) {
      for (const { from } of messages) waiting.set(from, (waiting.get(from) ?? 0) + 1)
    }
    const waits = ({ from }: MissedMessage) => {
      if (from === null) return false
      return replacements?.get(from)?.replaces.some((id) => waiting.has(id)) === true
    }
    for (let lane = this.nextLane(waits); lane !== undefined; lane = this.nextLane(waits)) {
      const message = lane.shift()
      assert(message !== undefined)
      const left = (waiting.get(message.from) ?? 0) - 1
      if (left > 0) waiting.set(message.from, left)
      else waiting.delete(message.from)
      yield message
    }
  }

  private nextLane(waits: (message: MissedMessage) => boolean): Fifo<MissedMessage> | undefined {
    let next: Fifo<MissedMessage> | undefined
    let soonest = Infinity
    for (const lane of this.lanes.values()) {
      const message = lane.peek()
      if (message === undefined) continue
      let { time } = message
      if (waits(message)) time = Infinity
      if (next !== undefined && time >= soonest) continue
      next = lane
      soonest = time
    }
    return next
  }

  drop(): void {
    this.memory.release()
  }
}
