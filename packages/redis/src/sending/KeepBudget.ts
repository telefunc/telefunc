export { KeepBudget, keptMsMax }
export type { Keep }

import { getBroadcastConfig } from 'telefunc/__internal'
import { WORD, HEADER_BYTES } from '../ordering/orderLayout.js'

/** How Redis keeps a message for the servers that miss it: for at least `ms`, in a list of at most `listBytes`,
 *  0 where it isn't kept. */
type Keep = { ms: number; listBytes: number }

/** For how long Redis keeps a message at most: a list goes once it is twice as old as `Keep.ms`. */
function keptMsMax(): number {
  return 2 * getBroadcastConfig().reconnectTimeout
}

/** What a message takes beside its payload, at most: its place, its ordering and its ids. */
const FRAME_BYTES = WORD + HEADER_BYTES

/** What this server put aside in Redis within `config.broadcast.reconnectTimeout`, all keys together, counted here as
 *  Redis has no cheap total over its keys. It turns as a key's two lists do (`KEEP_LUA`). */
class KeepBudget {
  private recent = 0
  private older = 0
  private startedAt = 0

  /** How a message with `payloadBytes` is kept, which it counts. */
  keep(payloadBytes: number): Keep {
    const { reconnectTimeout: ms, maxMemory, maxKeyMemory } = getBroadcastConfig()
    this.turn(ms)
    const bytes = payloadBytes + FRAME_BYTES
    const listBytes = Math.floor(maxKeyMemory / 2)
    if (bytes > listBytes || this.recent + this.older + bytes > maxMemory) return { ms, listBytes: 0 }
    this.recent += bytes
    return { ms, listBytes }
  }

  private turn(ms: number): void {
    const now = performance.now()
    const age = now - this.startedAt
    if (age < ms) return
    if (age < 2 * ms) this.older = this.recent
    else this.older = 0
    this.recent = 0
    this.startedAt = now
  }
}
