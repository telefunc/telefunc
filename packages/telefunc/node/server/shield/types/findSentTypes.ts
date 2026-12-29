export { findSentTypes }

import { isObject } from '../../../../utils/isObject.js'
import { getLiveTypes } from './LiveTypeFinder.js'
import type { LiveType } from './LiveType.js'
import type { Type } from './Type.js'

/** Finds the functions and channels that a page sent, with their types, where `type` isn't what checks the arguments. */
function findSentTypes(args: unknown[], type: Type): [value: unknown, type: LiveType][] {
  const found: [unknown, LiveType][] = []
  const values: [unknown, readonly Type[]][] = [[args, [type]]]
  // This loop also goes over the values that it adds: they can be nested deeper than the call stack is.
  for (const [value, types] of values) {
    for (const live of types.flatMap(getLiveTypes)) found.push([value, live])
    if (value instanceof Map || value instanceof Set) {
      values.push([[...value], types.flatMap((type) => type.inside(value, ''))])
    } else if (isObject(value)) {
      for (const [key, field] of Object.entries(value)) {
        const fieldTypes = types.flatMap((type) => type.inside(value, key))
        if (fieldTypes.length > 0) values.push([field, fieldTypes])
      }
    }
  }
  return found
}
