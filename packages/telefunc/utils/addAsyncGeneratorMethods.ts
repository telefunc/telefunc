export { addAsyncGeneratorMethods }

import { assertUsage } from './assert.js'
import { isAsyncGenerator } from './isAsyncGenerator.js'
import { objectAssign } from './objectAssign.js'

/** Gives `promise` the methods of the async generator that `getGenerator()` resolves to, so `for await...of` and
 *  `.next()` work on it without an intermediate `await`. */
function addAsyncGeneratorMethods(
  promise: Promise<unknown>,
  getGenerator: () => Promise<AsyncGenerator<unknown>> = resolveGenerator(promise),
) {
  // Only `.next()` goes through it: `.return()` and `.throw()` go to the generator, which ends even if never pulled
  const iter = (async function* () {
    return yield* await getGenerator()
  })()
  objectAssign(promise, {
    next: (...args: [] | [unknown]) => iter.next(...args),
    return: async (value?: unknown) => (await getGenerator()).return(value),
    throw: async (e?: unknown) => (await getGenerator()).throw(e),
    [Symbol.asyncDispose]: async () => {
      await (await getGenerator()).return(undefined)
    },
    [Symbol.asyncIterator]: () => promise,
  })
}

// A call may resolve to another value, which is awaited: only a generator method checks it's a generator
function resolveGenerator(promise: Promise<unknown>): () => Promise<AsyncGenerator<unknown>> {
  let generator: Promise<AsyncGenerator<unknown>> | undefined
  return () =>
    (generator ??= promise.then((value) => {
      assertUsage(isAsyncGenerator(value), '`for await...of` can only be used for an async generator telefunction')
      return value
    }))
}
