export { readValue }

import { assert } from '../../../../utils/assert.js'
import { isObject } from '../../../../utils/isObject.js'
import { setOwnProperty } from '../../../../utils/setOwnProperty.js'
import { Check, type ShieldedValues } from './Check.js'
import { CollectionType } from './CollectionType.js'
import { ListType } from './ListType.js'
import { ObjectType } from './ObjectType.js'
import { Mismatch } from './Mismatch.js'
import type { Type } from './Type.js'

/** `value` if `type` declares all its fields, else a copy without the others. Only a call can hold functions and
 *  channels, which `shielded` has. */
function readValue<T>(type: Type, value: T, shielded?: ShieldedValues): T | Mismatch
function readValue(type: Type, value: unknown, shielded: ShieldedValues = new Set()): unknown {
  const check = new Check(shielded)
  try {
    const refusal = type.check(value, check)
    if (refusal) return refusal
    if (check.foundUndeclared) return copyDeclared(value, [type], check)
    return value
  } catch (err) {
    // The call stack is full: no value of an app is that deep.
    if (err instanceof RangeError) return new Mismatch(value, { name: 'fewer levels' })
    throw err
  }
}

/** `value` is of all `types`. In a union, what one of the members declares is declared: `{ a: 1, b: 2 }` is of
 *  `{ a: number } | { b: number }`. */
function copyDeclared(value: unknown, types: readonly Type[], check: Check): unknown {
  if (!isObject(value)) return value
  const accepting = check.getAccepting(types, value)
  if (accepting.every((type) => type instanceof ObjectType)) return copyObject(value, accepting, check)
  if (Array.isArray(value) && accepting.every((type) => type instanceof ListType)) {
    return copyList(value, accepting, check)
  }
  if (accepting.every((type) => type instanceof CollectionType)) {
    const lists = accepting.map((type) => type.items)
    if (value instanceof Set) return new Set(copyList([...value], lists, check))
    if (value instanceof Map) return toMap(copyList([...value], lists, check))
  }
  // The type says nothing about what's inside: `any`, `{}`, a channel
  return value
}

function copyObject(value: Record<string, unknown>, objects: readonly ObjectType[], check: Check): object {
  const copy = {}
  for (const [key, field] of Object.entries(value)) {
    const types = objects.flatMap((object) => object.getTypes(key))
    if (types.length > 0) setOwnProperty(copy, key, copyDeclared(field, types, check))
  }
  return copy
}

function copyList(value: unknown[], lists: readonly ListType[], check: Check): unknown[] {
  return value.map((element, i) => {
    const types = lists.flatMap((list) => list.getType(i, list.getLength(value)) ?? [])
    return copyDeclared(element, types, check)
  })
}

function toMap(entries: unknown[]): Map<unknown, unknown> {
  const map = new Map()
  for (const entry of entries) {
    assert(Array.isArray(entry) && entry.length === 2)
    map.set(entry[0], entry[1])
  }
  return map
}
