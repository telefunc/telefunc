export function isAsyncGenerator(value: unknown): value is AsyncGenerator<unknown> {
  return hasAsyncGeneratorMethods(value) && typeof value.then !== 'function'
}

/** The promise of a call that may resolve to an async generator: it has the generator's methods (`addAsyncGeneratorMethods()`) */
export function isPendingCall(value: unknown): value is Promise<unknown> & AsyncGenerator<unknown> {
  return hasAsyncGeneratorMethods(value) && typeof value.then === 'function'
}

function hasAsyncGeneratorMethods(value: unknown): value is Record<string | symbol, unknown> {
  if (value == null || typeof value !== 'object') return false
  const obj = value as Record<string | symbol, unknown>
  return (
    typeof obj.next === 'function' &&
    typeof obj.return === 'function' &&
    typeof obj.throw === 'function' &&
    typeof obj[Symbol.asyncIterator] === 'function'
  )
}
