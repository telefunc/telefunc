export { verifyChange, isListing, addKept, isKept }

import { stringify } from '@brillout/json-serializer/stringify'
import { getGlobalObject } from '../../../utils/getGlobalObject.js'
import { getOrCreate } from '../../../utils/getOrCreate.js'

/** The values that one field had. Their texts are written when an object first asks for the field, as a value can contain
 *  those of every level below it. */
type KeptField = { values: unknown[]; texts?: Set<string> }

const state = getGlobalObject('shield/keptFields.ts', {
  /** While `verifyChange()` runs: the fields of the previous value that an object type doesn't declare, by that type. */
  kept: new Map<object, Map<string, KeptField>>(),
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
  const fields = getOrCreate(state.kept, type, () => new Map<string, KeptField>())
  getOrCreate(fields, key, () => ({ values: [] })).values.push(value)
}

/** Whether an object of this type had the field before, with the same value: an item of a list may have moved. */
function isKept(type: object, key: string, value: unknown): boolean {
  const field = state.kept.get(type)?.get(key)
  if (!field) return false
  field.texts ??= new Set(field.values.map((previous) => stringify(previous)))
  return field.texts.has(stringify(value))
}
