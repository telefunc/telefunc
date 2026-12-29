export { getInside }

import type { Type } from './Type.js'

/** The types of what `value`, which is of `types`, holds at `key`. Each only once: the members of a union often share
 *  one, and a page decides how many levels a value has. */
function getInside(types: readonly Type[], value: object, key: string): readonly Type[] {
  return [...new Set(types.flatMap((type) => type.inside(value, key)))]
}
