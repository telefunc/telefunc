export { get }

import { isObject } from './isObject.js'
import { isPrototypeKey } from './isPrototypeKey.js'

/** Read a nested value following own properties along `segments` into `value`. Returns
 *  `defaultValue` if a segment is a prototype key, a hop isn't an own property of an object,
 *  or the final slot is `undefined`. Takes raw segments — no escape knowledge. */
function get<TDefault = unknown>(value: unknown, segments: readonly string[], defaultValue?: TDefault): TDefault {
  let current: unknown = value
  for (const key of segments) {
    if (isPrototypeKey(key) || !isObject(current) || !Object.hasOwn(current, key)) return defaultValue as TDefault
    current = current[key]
  }
  return current === undefined ? (defaultValue as TDefault) : (current as TDefault)
}
