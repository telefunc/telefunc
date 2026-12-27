export { oncePerObject }

import { isObject } from './isObject.js'

/** `fn()` can call itself through the function it returns: until the outermost call ends, it runs once per object. */
function oncePerObject<Rest extends unknown[], Result>(
  fn: (value: unknown, ...rest: Rest) => Result,
): (value: unknown, ...rest: Rest) => Result {
  let results: Map<object, Result> | null = null
  return (value, ...rest) => {
    if (!isObject(value)) return fn(value, ...rest)
    const isOutermost = results === null
    results ??= new Map()
    try {
      const result = results.get(value) ?? fn(value, ...rest)
      results.set(value, result)
      return result
    } finally {
      if (isOutermost) results = null
    }
  }
}
