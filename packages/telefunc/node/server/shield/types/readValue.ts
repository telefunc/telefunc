export { readValue, refuseUndeclared, dropUndeclared }
export type { ReadUndeclared }

import { assert } from '../../../../utils/assert.js'
import { isObject } from '../../../../utils/isObject.js'
import { setOwnProperty } from '../../../../utils/setOwnProperty.js'
import { Check, type ShieldedValues } from './Check.js'
import { CollectionType } from './CollectionType.js'
import { ListType } from './ListType.js'
import { ObjectType } from './ObjectType.js'
import { Mismatch } from './Mismatch.js'
import type { Type } from './Type.js'

/** What's read instead of a field that is left out */
const DROPPED = Symbol('dropped')

/** Reads a field that none of the types of its object declares: gives the field, `DROPPED`, or a `Mismatch`. */
type ReadUndeclared = (key: string, field: unknown, objects: readonly ObjectType[]) => unknown
const refuseUndeclared: ReadUndeclared = (_key, field) => new Mismatch(field)
const dropUndeclared: ReadUndeclared = () => DROPPED

type Collection = Map<unknown, unknown> | Set<unknown>

/** The value that the telefunction gets for `value`, or a `Mismatch`. `value` itself never changes. Only a
 *  call can hold functions and channels, which `shielded` has. */
function readValue(
  type: Type,
  value: unknown,
  readUndeclared: ReadUndeclared,
  shielded: ShieldedValues = new Set(),
): unknown {
  const check = new Check(shielded)
  try {
    const refusal = type.check(value, check)
    if (refusal) return refusal
    if (!check.foundUndeclared) return value
    return new FieldReader(check, readUndeclared).read([type], value)
  } catch (err) {
    // The call stack is full: no value of an app is that deep.
    if (err instanceof RangeError) return new Mismatch(value, { name: 'fewer levels' })
    throw err
  }
}

/** Goes through a value that its types accept, for the fields that none of them declares. In a union, what one of the
 *  members declares is declared: `{ a: 1, b: 2 }` is of `{ a: number } | { b: number }`. */
class FieldReader {
  constructor(
    private readonly check: Check,
    private readonly readUndeclared: ReadUndeclared,
  ) {}

  /** `value` is of all `types`. */
  read(types: readonly Type[], value: unknown): unknown {
    if (!isObject(value)) return value
    const accepting = this.check.getAccepting(types, value)
    if (accepting.every((type) => type instanceof ObjectType)) return this.readObject(accepting, value)
    if (Array.isArray(value) && accepting.every((type) => type instanceof ListType)) {
      return this.readList(accepting, value)
    }
    if (isCollection(value) && accepting.every((type) => type instanceof CollectionType)) {
      return this.readCollection(accepting, value)
    }
    // The type says nothing about what's inside: `any`, `{}`, a channel
    return value
  }

  private readCollection(collections: readonly CollectionType[], value: Collection): unknown {
    const items = [...value]
    const read = this.readList(
      collections.map((collection) => collection.items),
      items,
    )
    if (read === items) return value
    if (read instanceof Mismatch) return read
    if (value instanceof Set) return new Set(read)
    const map = new Map()
    for (const entry of read) {
      assert(Array.isArray(entry) && entry.length === 2)
      map.set(entry[0], entry[1])
    }
    return map
  }

  private readList(lists: readonly ListType[], value: unknown[]): unknown[] | Mismatch {
    let output = value
    for (const [i, element] of value.entries()) {
      const types: Type[] = []
      for (const list of lists) {
        const length = list.getLength(value)
        const type = list.getType(i, length)
        if (type) types.push(type)
      }
      const read = this.read(types, element)
      if (read instanceof Mismatch) return read.at(i)
      if (Object.is(read, element)) continue
      if (output === value) output = [...value]
      output[i] = read
    }
    return output
  }

  private readObject(objects: readonly ObjectType[], value: Record<string, unknown>): unknown {
    const output = {}
    let isChanged = false
    for (const key of Object.keys(value)) {
      const field = value[key]
      const read = this.readField(objects, key, field)
      if (read instanceof Mismatch) {
        if (objects.some((object) => object.inner.fields.has(key))) return read.at(key)
        return read.atUnknownKey(key)
      }
      if (!Object.is(read, field)) isChanged = true
      if (read !== DROPPED) setOwnProperty(output, key, read)
    }
    if (isChanged) return output
    return value
  }

  private readField(objects: readonly ObjectType[], key: string, field: unknown): unknown {
    const types: Type[] = []
    for (const object of objects) types.push(...object.getTypes(key))
    if (types.length === 0) return this.readUndeclared(key, field, objects)
    return this.read(types, field)
  }
}

function isCollection(value: unknown): value is Collection {
  return value instanceof Map || value instanceof Set
}
