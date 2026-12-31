export { whileAway }
export type { RunStep }

import { NotRunError, Outage } from 'telefunc/__internal'
import type { RoomDriver } from './contract.js'

type RunStep = <T>(kind: 'read' | 'write' | 'once', step: () => Promise<T>) => Promise<T>

function whileAway(driver: RoomDriver, mode: 'wait' | 'once'): RunStep {
  let until: number | undefined
  return async (kind, step) => {
    let outage: Outage | undefined
    for (;;) {
      try {
        return await step()
      } catch (cause) {
        if (kind === 'once') throw driver.failure?.(cause, 'write') ?? cause
        const error = driver.failure?.(cause, kind) ?? cause
        if (mode === 'once' || !(error instanceof NotRunError) || driver.stopped) throw error
        if (error.code === 'denied' || error.code === 'failed') throw error
        outage ??= new Outage()
        until ??= outage.expiresAt(performance.now())
        const left = until - performance.now()
        if (left <= 0) throw error
        const delay = Math.min(outage.nextDelay(), left)
        await new Promise((resolve) => setTimeout(resolve, delay))
        if (performance.now() >= until || driver.stopped) throw error
      }
    }
  }
}
