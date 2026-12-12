export { addAsyncGeneratorMethods }

import { objectAssign } from './objectAssign.js'

/** Gives `promise` the methods of the async generator that `getGenerator()` resolves to, so `for await...of` and
 *  `.next()` work on it without an intermediate `await`. */
function addAsyncGeneratorMethods(promise: Promise<unknown>, getGenerator: () => Promise<AsyncGenerator<unknown>>) {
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
