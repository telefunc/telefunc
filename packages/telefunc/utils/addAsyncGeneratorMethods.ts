export { addAsyncGeneratorMethods }

import { objectAssign } from './objectAssign.js'

/** Gives `promise` the methods of the async generator that `generator` resolves to, so `for await...of` and `.next()`
 *  work on it without an intermediate `await`. */
function addAsyncGeneratorMethods(promise: Promise<unknown>, generator: Promise<AsyncGenerator<unknown>>) {
  // Only `.next()` goes through it: `.return()` and `.throw()` go to the generator, which ends even if never pulled
  const iter = (async function* () {
    yield* await generator
  })()
  objectAssign(promise, {
    next: (...args: [] | [unknown]) => iter.next(...args),
    return: async (value?: unknown) => (await generator).return(value),
    throw: async (e?: unknown) => (await generator).throw(e),
    [Symbol.asyncDispose]: async () => {
      await (await generator).return(undefined)
    },
    [Symbol.asyncIterator]: () => promise,
  })
}
