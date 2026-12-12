export { addAsyncGeneratorInterface }

import { addAsyncGeneratorMethods } from '../../utils/addAsyncGeneratorMethods.js'
import { assertUsage } from '../../utils/assert.js'
import { isAsyncGenerator } from '../../utils/isAsyncGenerator.js'
import { setAbortController } from '../abort.js'
import { setCloseHandlers } from '../close.js'

/** Augment a promise with the AsyncGenerator interface
 *  so `for await...of` works directly without an intermediate `await`. */
function addAsyncGeneratorInterface(promise: Promise<unknown>, abortController: AbortController) {
  // Single execution path: resolves to the real generator once the HTTP response is parsed.
  const resolvedGen: Promise<AsyncGenerator<unknown>> = (async () => {
    const returnValue = await promise
    assertUsage(isAsyncGenerator(returnValue), '`for await...of` can only be used for an async generator telefunction')
    setAbortController(returnValue, abortController)
    return returnValue
  })()

  // Register close handler synchronously so close(promise) works immediately,
  // even before the HTTP response arrives. The handler delegates to the real
  // generator once resolved, triggering cancelIndex on the demuxer.
  // resolvedGen.catch: suppresses unhandledRejection on the monitoring branch only —
  // the rejection still propagates through every awaited path (.next, .return, .throw).
  resolvedGen.catch(() => {})
  const closeHandlers = new WeakMap<object, () => void>()
  closeHandlers.set(promise as object, () => {
    void resolvedGen.then((g) => g.return(undefined)).catch(() => {})
  })
  setCloseHandlers(promise, closeHandlers)

  addAsyncGeneratorMethods(promise, { getGenerator: () => resolvedGen })
}
