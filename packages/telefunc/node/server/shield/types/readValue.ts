export { readValue }

import { assert } from '../../../../utils/assert.js'
import { getOrCreate } from '../../../../utils/getOrCreate.js'
import { getOwn } from '../../../../utils/getOwn.js'
import { isObject } from '../../../../utils/isObject.js'
import { isPlainObject } from '../../../../utils/isPlainObject.js'
import { setOwnProperty } from '../../../../utils/setOwnProperty.js'
import { Check, type ShieldedValues } from './Check.js'
import { CollectionType } from './CollectionType.js'
import { ListType } from './ListType.js'
import { ObjectType } from './ObjectType.js'
import { Mismatch } from './Mismatch.js'
import type { Type } from './Type.js'
import { walk } from './walk.js'

type Collection = Map<unknown, unknown> | Set<unknown>

/** Only a call can hold functions and channels, which `shielded` has. */
function readValue<T>(type: Type, value: T, shielded?: ShieldedValues, previous?: unknown): T | Mismatch
function readValue(type: Type, value: unknown, shielded: ShieldedValues = new Set(), previous?: unknown): unknown {
  const check = new Check(shielded)
  try {
    const refusal = type.check(value, check)
    if (refusal) return refusal
    if (!check.foundUndeclared && previous === undefined) return value
    const reader = new FieldReader(check)
    if (previous !== undefined) reader.keepServerFields(type, previous)
    return reader.read([type], value, previous)
  } catch (err) {
    // The call stack is full: no value of an app is that deep.
    if (err instanceof RangeError) return new Mismatch(value, { name: 'fewer levels' })
    throw err
  }
}

/** Keep the fields that at least one accepting member of a union declares. */
class FieldReader {
  private serverFields?: Map<unknown, Set<string>>

  constructor(private readonly check: Check) {}

  // A change can switch union members. Only the fields undeclared before the change belong to the server.
  keepServerFields(type: Type, previous: unknown): void {
    this.serverFields = new Map()
    for (const [part, value] of walk(type, previous, this.check)) {
      if (!(part instanceof ObjectType) || !isPlainObject(value)) continue
      const keys = getOrCreate(this.serverFields, value, () => new Set(Object.keys(value)))
      for (const key of keys) {
        if (part.getTypes(key).length > 0) keys.delete(key)
      }
    }
  }

  read(types: readonly Type[], value: unknown, previous?: unknown): unknown {
    if (!isObject(value) || value === previous) return value
    const accepting = this.check.getAccepting(types, value)
    if (accepting.every((type) => type instanceof ObjectType)) return this.readObject(accepting, value, previous)
    if (Array.isArray(value) && accepting.every((type) => type instanceof ListType)) {
      return this.readList(accepting, value, previous)
    }
    if (isCollection(value) && accepting.every((type) => type instanceof CollectionType)) {
      return this.readCollection(accepting, value, previous)
    }
    // The type says nothing about what's inside: `any`, `{}`, a channel
    return value
  }

  private readCollection(collections: readonly CollectionType[], value: Collection, previous: unknown): Collection {
    const items = [...value]
    const lists = collections.map((collection) => collection.items)
    let before
    if (previous instanceof Set) before = [...previous]
    if (previous instanceof Map && value instanceof Map)
      before = [...value.keys()].map((key) => [undefined, previous.get(key)])
    const read = this.readList(lists, items, before)
    if (read === items) return value
    if (value instanceof Set) return new Set(read)
    const map = new Map()
    for (const entry of read) {
      assert(Array.isArray(entry) && entry.length === 2)
      map.set(entry[0], entry[1])
    }
    return map
  }

  private readList(lists: readonly ListType[], value: unknown[], previous: unknown): unknown[] {
    let output = value
    let before: unknown[] = []
    if (Array.isArray(previous)) before = previous
    for (const [i, element] of value.entries()) {
      const types: Type[] = []
      for (const list of lists) {
        const length = list.getLength(value)
        const type = list.getType(i, length)
        if (type) types.push(type)
      }
      const read = this.read(types, element, before[i])
      if (Object.is(read, element)) continue
      if (output === value) output = [...value]
      output[i] = read
    }
    return output
  }

  private readObject(objects: readonly ObjectType[], value: Record<string, unknown>, previous: unknown) {
    let output = value
    let before: Record<string, unknown> | undefined
    if (isPlainObject(previous)) before = previous
    for (const key of Object.keys(value)) {
      const types = objects.flatMap((object) => object.getTypes(key))
      if (types.length === 0) {
        if (output === value) output = { ...value }
        delete output[key]
        continue
      }
      const field = value[key]
      const read = this.read(types, field, before && getOwn(before, key))
      if (Object.is(read, field)) continue
      if (output === value) output = { ...value }
      setOwnProperty(output, key, read)
    }
    if (!before) return output
    for (const key of this.serverFields?.get(before) ?? []) {
      if (objects.some((object) => object.getTypes(key).length > 0)) continue
      if (output === value) output = { ...value }
      setOwnProperty(output, key, before[key])
    }
    return output
  }
}

function isCollection(value: unknown): value is Collection {
  return value instanceof Map || value instanceof Set
}
