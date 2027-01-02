export { raceTimeout }

import { createDeferred } from './createDeferred.js'
import { unrefTimer } from './unrefTimer.js'

/** Settles like `promise`, or like `onTimeout()` once `ms` pass first. */
async function raceTimeout<T>(promise: Promise<T>, ms: number, onTimeout: () => T): Promise<T> {
  const timeout = createDeferred<T>()
  const timer = unrefTimer(setTimeout(() => timeout.resolve(Promise.resolve().then(onTimeout)), ms))
  try {
    return await Promise.race([promise, timeout.promise])
  } finally {
    clearTimeout(timer)
  }
}
