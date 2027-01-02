export { HeardSenders }
export type { MessageId }

import { getBroadcastConfig } from '../../node/server/serverConfig.js'

/** One message: its sender, and its number among all that one sent. One that is sent again keeps it. */
type MessageId = { sender: bigint; count: number }

/** How much longer than a store keeps a message a sender is remembered. */
const REMEMBERED_PAST_KEPT_MS = 60_000

/** The last message a lane got from each sender: one whose number isn't higher is a copy, as a sender's come in
 *  order. One that sends nothing for longer than a copy of its last can still come is forgotten. */
class HeardSenders {
  private recent = new Map<bigint, number>()
  private older: Map<bigint, number> | null = null
  private startedAt = performance.now()

  /** The number of the last message from `sender`, 0 for none. */
  lastOf(sender: bigint): number {
    return this.recent.get(sender) ?? this.older?.get(sender) ?? 0
  }

  hear({ sender, count }: MessageId): void {
    const last = this.lastOf(sender)
    this.turn()
    this.recent.set(sender, Math.max(last, count))
  }

  /** Each sender is remembered until the second turn after its last message. */
  private turn(): void {
    const now = performance.now()
    if (now - this.startedAt < 2 * getBroadcastConfig().reconnectTimeout + REMEMBERED_PAST_KEPT_MS) return
    this.older = this.recent
    this.recent = new Map()
    this.startedAt = now
  }
}
