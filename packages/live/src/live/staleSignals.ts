export { staleSignals }

import type { Performance } from 'node:perf_hooks'
import { processWide } from '../util/processWide.js'

/** How often the pace is adjusted, in ms. */
const TICK = 20
/** The share of the event loop's time it may be busy before stale signals slow down. */
const BUSY = 0.7
/** Signals per second at the start and at the least: a few per tick even when the server is busy. */
const SLOWEST = 100
/** Node's, on its global `performance`: a Worker's has none. */
const eventLoopUtilization: Performance['eventLoopUtilization'] =
  (performance as Partial<Performance>).eventLoopUtilization?.bind(performance) ??
  (() => ({ idle: 0, active: 0, utilization: 0 }))

/**
 * Stale signals, sent as fast as this server can serve the refetches they cause: at once while the event loop has time
 * to spare, else in turn, so that many results changing at once (a public feed) don't queue every client's refetch in
 * front of other requests, and no result stays stale for good. Bun, Deno and Workers report no event loop use: there,
 * signals always go out at once.
 */
class StaleSignals {
  private readonly waiting: (() => void)[] = []
  /** Signals per second: rises while signals wait and the event loop has time to spare, halves while it doesn't. */
  private rate = SLOWEST
  /** Signals that may go out now. */
  private allowance = 1
  private last = performance.now()
  private usage = eventLoopUtilization()
  private ticking: ReturnType<typeof setInterval> | undefined
  private measuresLoad = false

  send(signal: () => void): void {
    if (!this.measuresLoad) {
      // Node measures the event loop's time once its loop runs; Bun, Deno and Workers never do: there's no pace to keep.
      const { idle, active } = eventLoopUtilization()
      this.measuresLoad = idle + active > 0
      if (!this.measuresLoad) return signal()
    }
    this.refill()
    if (this.waiting.length === 0 && this.allowance >= 1) {
      this.allowance--
      signal()
    } else this.waiting.push(signal)
    if (this.ticking) return
    this.usage = eventLoopUtilization()
    this.ticking = setInterval(() => this.tick(), TICK).unref()
  }

  private tick(): void {
    const usage = eventLoopUtilization()
    const busy = eventLoopUtilization(usage, this.usage).utilization
    this.usage = usage
    if (busy > BUSY) this.rate = Math.max(SLOWEST, this.rate / 2)
    else if (this.waiting.length > 0) this.rate *= 1.5
    this.refill()
    while (this.allowance >= 1) {
      const next = this.waiting.shift()
      if (!next) break
      this.allowance--
      next()
    }
    if (this.waiting.length === 0 && busy <= BUSY) {
      clearInterval(this.ticking)
      this.ticking = undefined
    }
  }

  private refill(): void {
    const now = performance.now()
    // Up to one tick's worth saved: a burst after a quiet spell goes out at the pace measured last.
    this.allowance = Math.min(this.allowance + ((now - this.last) * this.rate) / 1000, (this.rate * TICK) / 1000 + 1)
    this.last = now
  }
}

const staleSignals = processWide('staleSignals', () => new StaleSignals())
