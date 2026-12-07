export { RecentLeast }

import { LOSSY_RTT_WINDOW_MS } from '../constants.js'

/** The least of the values of the last `LOSSY_RTT_WINDOW_MS`. */
class RecentLeast {
  /** The values of the window that no later one undercuts, least first. */
  private readonly values: { value: number; at: number }[] = []

  get least(): number {
    return this.values[0]?.value ?? Number.POSITIVE_INFINITY
  }

  add(value: number, at: number): void {
    while ((this.values[0]?.at ?? at) < at - LOSSY_RTT_WINDOW_MS) this.values.shift()
    while ((this.values.at(-1)?.value ?? Number.NEGATIVE_INFINITY) >= value) this.values.pop()
    this.values.push({ value, at })
  }

  clear(): void {
    this.values.length = 0
  }
}
