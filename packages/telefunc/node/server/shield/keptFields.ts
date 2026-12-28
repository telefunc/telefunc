export { verifyChange, isListing, addKept, isKept }

import { stringify } from '@brillout/json-serializer/stringify'
import { getGlobalObject } from '../../../utils/getGlobalObject.js'
import { getOrCreate } from '../../../utils/getOrCreate.js'
import { isPlainObject } from '../../../utils/isPlainObject.js'

const state = getGlobalObject('shield/keptFields.ts', {
  /** While `verifyChange()` runs: the fields of the previous value that an object type doesn't declare, by that type. */
  kept: new Map<object, Map<string, Set<number>>>(),
  /** See `numberOf()` */
  numbers: new Map<unknown, number>(),
  numberOfText: new Map<string, number>(),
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
    state.numbers.clear()
    state.numberOfText.clear()
  }
}

function isListing(): boolean {
  return state.isListing
}

function addKept(type: object, key: string, value: unknown): void {
  const fields = getOrCreate(state.kept, type, () => new Map<string, Set<number>>())
  getOrCreate(fields, key, () => new Set()).add(numberOf(value))
}

/** Whether an object of this type had the field before, with the same value: an item of a list may have moved. */
function isKept(type: object, key: string, value: unknown): boolean {
  const numbers = state.kept.get(type)?.get(key)
  return numbers !== undefined && numbers.has(numberOf(value))
}

/** The same number for the same value. That of an object is made of its fields' numbers, so each level is written once. */
function numberOf(value: unknown): number {
  return getOrCreate(state.numbers, value, () => {
    const text = textOf(value)
    return getOrCreate(state.numberOfText, text, () => state.numberOfText.size)
  })
}

function textOf(value: unknown): string {
  if (Array.isArray(value)) return `list ${value.map(numberOf)}`
  if (!isPlainObject(value)) return stringify(value)
  const fields = Object.entries(value).map(([key, field]) => [key, numberOf(field)])
  return `object ${JSON.stringify(fields)}`
}
