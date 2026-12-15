export { set }

import { assert } from './assert.js'
import { isObject } from './isObject.js'

/** Write `value` into the slot identified by `segments` in `root`. Mutates in place; intermediate
 *  segments must already exist as own properties on objects. Takes raw segments — no escape knowledge. */
function set(root: unknown, segments: readonly string[], value: unknown): void {
  assert(segments.length > 0)
  let current: unknown = root
  for (let i = 0; i < segments.length - 1; i++) {
    const key = segments[i]!
    assert(isObject(current))
    assert(Object.hasOwn(current, key))
    current = current[key]
  }
  const last = segments[segments.length - 1]!
  assert(isObject(current))
  // Unlike `current[last] = value`, an absent `__proto__` key becomes an own property instead of changing the prototype.
  Object.defineProperty(current, last, { value, enumerable: true, writable: true, configurable: true })
}
