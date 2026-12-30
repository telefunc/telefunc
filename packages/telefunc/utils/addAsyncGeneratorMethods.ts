export { addAsyncGeneratorMethods, resolveGenerator }

import { createDeferred } from './createDeferred.js'
import { isAsyncGenerator } from './isAsyncGenerator.js'
import { objectAssign } from './objectAssign.js'

/** Gives `promise` the methods of the async generator that `getGenerator()` resolves to, so `for await...of` and
 *  `.next()` work on it without an intermediate `await`. A `.return()` before `promise` settles ends it at once: it
 *  calls `stop()`, and ends the generator `promise` may still resolve to without pulling it. Returns a close callback
 *  that gracefully stops a pending or generator-settled call and does nothing on a settled scalar. */
function addAsyncGeneratorMethods(
  promise: Promise<unknown>,
  {
    getGenerator = resolveGenerator(promise),
    stop = () => {},
  }: { getGenerator?: () => Promise<AsyncGenerator<unknown>>; stop?: () => void } = {},
): () => void {
  let isSettled = false
  let isSettledGenerator = false
  let isStopped = false
  const stopped = createDeferred<AsyncGenerator<unknown>>()
  let acquisition: Promise<AsyncGenerator<unknown>> | undefined
  const acquire = () => (acquisition ??= Promise.race([getGenerator(), stopped.promise]))
  promise.then(
    (value) => {
      isSettled = true
      isSettledGenerator = isAsyncGenerator(value)
      if (isStopped && isSettledGenerator) void (value as AsyncGenerator).return(undefined).catch(() => {})
    },
    () => {
      isSettled = true
    },
  )
  const iter = (async function* () {
    const generator = await acquire()
    if (isStopped) return undefined
    return yield* generator
  })()
  const end = async (value?: unknown): Promise<IteratorResult<unknown>> => {
    if (isStopped) return iter.return(value)
    if (isSettled) return (await acquire()).return(value)
    isStopped = true
    stopped.resolve(iter)
    stop()
    return iter.return(value)
  }
  objectAssign(promise, {
    next: (...args: [] | [unknown]) => iter.next(...args),
    return: end,
    throw: async (e?: unknown) => (isStopped ? iter.throw(e) : (await acquire()).throw(e)),
    [Symbol.asyncDispose]: async () => {
      await end(undefined)
    },
    [Symbol.asyncIterator]: () => promise,
  })
  return () => {
    if (isSettled && !isSettledGenerator) return
    void end(undefined).catch(() => {})
  }
}

function resolveGenerator(promise: Promise<unknown>): () => Promise<AsyncGenerator<unknown>> {
  let generator: Promise<AsyncGenerator<unknown>> | undefined
  return () => (generator ??= promise.then(toAsyncGenerator))
}

/** What a call resolved to, as an async generator. Any other value is given once: Solid iterates over a call's promise,
 *  because it has `Symbol.asyncIterator`. */
function toAsyncGenerator(value: unknown): AsyncGenerator<unknown> {
  if (isAsyncGenerator(value)) return value
  return (async function* () {
    yield value
  })()
}
