export { verifyChange, isListing, addKept, isKept }

import { stringify } from '@brillout/json-serializer/stringify'
import { getGlobalObject } from '../../../utils/getGlobalObject.js'
import { getOrCreate } from '../../../utils/getOrCreate.js'

const state = getGlobalObject('shield/keptFields.ts', {
  /** While `verifyChange()` runs: the fields of the previous value that an object type doesn't declare, by that type. */
  kept: new Map<object, Set<string>>(),
  isListing: false,
})

/** Verifies `value`, where a field that the type doesn't declare may stay as it is in `previous`. */
function verifyChange(value: unknown, previous: unknown, verify: (value: unknown) => true | string): true | string {
  if (verify(value) === true) return true
  try {
    state.isListing = true
    verify(previous)
    state.isListing = false
    return verify(value)
  } finally {
    state.isListing = false
    state.kept.clear()
  }
}

function isListing(): boolean {
  return state.isListing
}

function addKept(type: object, key: string, value: unknown): void {
  getOrCreate(state.kept, type, () => new Set()).add(stringify([key, value]))
}

/** Whether an object of this type had the field before, with the same value: an item of a list may have moved. */
function isKept(type: object, key: string, value: unknown): boolean {
  return state.kept.get(type)?.has(stringify([key, value])) ?? false
}
