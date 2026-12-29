export { mapMaybePromise }

import { isPromise } from './isPromise.js'

/** Calls `fn` at once on a value that isn't a promise: what's synchronous stays synchronous. */
function mapMaybePromise<T, R>(value: T | Promise<T>, fn: (value: T) => R): R | Promise<R> {
  if (isPending(value)) return value.then(fn)
  return fn(value)
}

function isPending<T>(value: T | Promise<T>): value is Promise<T> {
  return isPromise(value)
}
