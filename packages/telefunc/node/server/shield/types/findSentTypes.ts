export { findSentTypes }

import { isObject } from '../../../../utils/isObject.js'
import { getInside } from './getInside.js'
import { getLiveTypes } from './getLiveTypes.js'
import type { Type } from './Type.js'
import { addLive, type Live } from './Walk.js'

/** Finds the functions and channels that a page sent, with their types, where a `shield()` checks the arguments. */
function findSentTypes(args: unknown[], type: Type): Live {
  const found: Live = new Map()
  const values: [value: unknown, types: readonly Type[]][] = [[args, [type]]]
  // This loop also goes over the values that it adds: they can be nested deeper than the call stack is.
  for (const [value, types] of values) {
    const live = types.flatMap((type) => getLiveTypes(type, value))
    if (live.length > 0) addLive(found, value, live)
    if (value instanceof Map || value instanceof Set) {
      values.push([[...value], getInside(types, value, '')])
    } else if (isObject(value)) {
      for (const [key, field] of Object.entries(value)) {
        const fieldTypes = getInside(types, value, key)
        if (fieldTypes.length > 0) values.push([field, fieldTypes])
      }
    }
  }
  return found
}
