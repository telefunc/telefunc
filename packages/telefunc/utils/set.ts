export { set }

import { assert } from './assert.js'
import { isObject } from './isObject.js'
import { isPrototypeKey } from './isPrototypeKey.js'

/** Write `value` into the slot identified by `segments` in `root`. Mutates in place; intermediate
 *  segments must already exist as own properties on objects. Rejects prototype-related keys.
 *  Takes raw segments — no escape knowledge. */
function set(root: unknown, segments: readonly string[], value: unknown): void {
  assert(segments.length > 0)
  let current: unknown = root
  for (let i = 0; i < segments.length - 1; i++) {
    const key = segments[i]!
    assert(!isPrototypeKey(key))
    assert(isObject(current))
    assert(Object.hasOwn(current, key))
    current = current[key]
  }
  const last = segments[segments.length - 1]!
  assert(!isPrototypeKey(last))
  assert(isObject(current))
  current[last] = value
}
