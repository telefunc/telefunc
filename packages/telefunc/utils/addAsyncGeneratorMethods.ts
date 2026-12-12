export { addAsyncGeneratorMethods }

import { assertUsage } from './assert.js'
import { isAsyncGenerator } from './isAsyncGenerator.js'
import { objectAssign } from './objectAssign.js'

/** Gives `promise` the methods of the async generator that `getGenerator()` resolves to, so `for await...of` and
 *  `.next()` work on it without an intermediate `await`. A `.return()` before `promise` settles ends it at once: it
 *  calls `stop()`, and ends the generator `promise` may still resolve to without pulling it. */
function addAsyncGeneratorMethods(
  promise: Promise<unknown>,
  {
    getGenerator = resolveGenerator(promise),
    stop = () => {},
  }: { getGenerator?: () => Promise<AsyncGenerator<unknown>>; stop?: () => void } = {},
) {
  let isSettled = false
  let isStopped = false
  let wakeStop: (() => void) | undefined
  const stopped = new Promise<null>((resolve) => {
    wakeStop = () => resolve(null)
  })
  promise.then(
    (value) => {
      isSettled = true
      if (isStopped && isAsyncGenerator(value)) void value.return(undefined).catch(() => {})
    },
    () => {
      isSettled = true
    },
  )
  // Only `.next()` goes through it: `.return()` and `.throw()` go to the generator, which ends even if never pulled
  const iter = (async function* () {
    const generator = await Promise.race([
      getGenerator().catch((err) => {
        if (isStopped) return null
        throw err
      }),
      stopped,
    ])
    if (generator === null || isStopped) return undefined
    return yield* generator
  })()
  const end = async (value?: unknown): Promise<IteratorResult<unknown>> => {
    if (isStopped) return iter.return(value)
    if (isSettled) return (await getGenerator()).return(value)
    isStopped = true
    wakeStop?.()
    stop()
    return iter.return(value)
  }
  objectAssign(promise, {
    next: (...args: [] | [unknown]) => iter.next(...args),
    return: end,
    throw: async (e?: unknown) => (isStopped ? iter.throw(e) : (await getGenerator()).throw(e)),
    [Symbol.asyncDispose]: async () => {
      await end(undefined)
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
