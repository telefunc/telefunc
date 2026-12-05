export { replaceParsedValues }

import { isObject } from '../../../../utils/isObject.js'

/** Substitutes values in the containers built by json-serializer. A substituted value is opaque. */
function replaceParsedValues(value: unknown, replacements: ReadonlyMap<object, unknown>): unknown {
  if (!isObject(value)) return value
  if (replacements.has(value)) return replacements.get(value)
  if (Array.isArray(value)) {
    value.forEach((item, i) => {
      value[i] = replaceParsedValues(item, replacements)
    })
  } else if (value instanceof Map) {
    const entries = [...value]
    value.clear()
    for (const [key, item] of entries) {
      value.set(replaceParsedValues(key, replacements), replaceParsedValues(item, replacements))
    }
  } else if (value instanceof Set) {
    const items = [...value]
    value.clear()
    for (const item of items) value.add(replaceParsedValues(item, replacements))
  } else {
    const prototype = Object.getPrototypeOf(value)
    if (prototype === Object.prototype || prototype === null) {
      for (const key of Object.keys(value)) value[key] = replaceParsedValues(value[key], replacements)
    }
  }
  return value
}
