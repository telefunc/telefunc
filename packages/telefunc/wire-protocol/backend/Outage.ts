export { Outage, RETRY_DELAY_MIN_MS, RETRY_DELAY_MAX_MS }

import { getBroadcastConfig } from '../../node/server/serverConfig.js'

const RETRY_DELAY_MIN_MS = 50
const RETRY_DELAY_MAX_MS = 2_000

/** From when a store can't be reached: how often it is tried, and how long a publish waits for it. */
class Outage {
  private readonly since = performance.now()
  private retryDelay = RETRY_DELAY_MIN_MS

  /** How long to wait before the next try, longer each time. */
  nextDelay(): number {
    const delay = this.retryDelay
    this.retryDelay = Math.min(delay * 2, RETRY_DELAY_MAX_MS)
    return delay
  }

  /** When a publish made at `madeAt` (`performance.now()`) waited for `config.broadcast.reconnectTimeout`. */
  expiresAt(madeAt: number): number {
    return Math.max(madeAt, this.since) + getBroadcastConfig().reconnectTimeout
  }
}
