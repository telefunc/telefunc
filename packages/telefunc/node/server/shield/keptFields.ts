export { verifyChange, isKept }

import { stringify } from '@brillout/json-serializer/stringify'
import { getGlobalObject } from '../../../utils/getGlobalObject.js'
import { isPlainObject } from '../../../utils/isPlainObject.js'

const { before } = getGlobalObject('shield/keptFields.ts', {
  /** While `verifyChange()` runs: each object of the new value, with the one that was in its place before. */
  before: new Map<object, Record<string, unknown>>(),
})

/** Runs `verify()` on `value`, where a field that the type doesn't declare may stay as it is in `previous`. */
function verifyChange<T>(value: unknown, previous: unknown, verify: () => T): T {
  try {
    pair(value, previous)
    return verify()
  } finally {
    before.clear()
  }
}

/** Whether the field was there before, with the same value. */
function isKept(object: Record<string, unknown>, key: string): boolean {
  const previous = before.get(object)
  if (!previous || !Object.hasOwn(previous, key)) return false
  return stringify(previous[key]) === stringify(object[key])
}

function pair(value: unknown, previous: unknown): void {
  if (isPlainObject(value) && isPlainObject(previous)) {
    before.set(value, previous)
    for (const key of Object.keys(value)) pair(value[key], previous[key])
    return
  }
  const previousItems = getItems(previous)
  if (previousItems.length === 0) return
  // An item moves when one before it is removed
  const unchanged = new Map(previousItems.map((item) => [stringify(item), item]))
  getItems(value).forEach((item, i) => pair(item, unchanged.get(stringify(item)) ?? previousItems[i]))
}

function getItems(value: unknown): unknown[] {
  if (Array.isArray(value) || value instanceof Map || value instanceof Set) return [...value]
  return []
}
