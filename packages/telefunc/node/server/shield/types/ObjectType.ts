export { ObjectType }

import { getOwn } from '../../../../utils/getOwn.js'
import { isObject } from '../../../../utils/isObject.js'
import { isPlainObject } from '../../../../utils/isPlainObject.js'
import type { Check } from './Check.js'
import { Mismatch } from './Mismatch.js'
import { ConstType } from './scalars.js'
import { CompoundType, type Part, type Type } from './Type.js'
import { UnionType } from './UnionType.js'

type ObjectTypes = {
  fields: ReadonlyMap<string, Type>
  /** The fields that an object may have beside the declared ones: ``{ [key: `data-${string}`]: number }`` */
  indexes?: readonly Index[]
}
type Index = { key: Type; value: Type }

class ObjectType extends CompoundType<ObjectTypes> {
  readonly name = 'object'
  private tags: [key: string, type: Type][] | undefined

  fits(value: unknown): boolean {
    if (!isPlainObject(value)) return false
    this.tags ??= [...this.inner.fields].filter(([, type]) => isTag(type))
    return this.tags.every(([key, type]) => type.fits(getOwn(value, key)))
  }

  check(value: unknown, check: Check): Mismatch | undefined {
    if (!isPlainObject(value)) return new Mismatch(value, this)
    const { fields, indexes = [] } = this.inner
    for (const [key, type] of fields) {
      const refusal = type.check(getOwn(value, key), check)
      if (refusal) return refusal.at(key)
    }
    for (const key of Object.keys(value)) {
      if (fields.has(key)) continue
      const field = value[key]
      let declared = false
      for (const index of indexes) {
        if (!matchesKey(index, key)) continue
        declared = true
        if (isObject(field) && check.accepts(index.value, field)) continue
        const refusal = index.value.check(field, check)
        if (refusal) return refusal.atUnknownKey(key)
      }
      if (!declared) check.foundUndeclared = true
    }
    return undefined
  }

  getParts(value: unknown): Part[] {
    if (!isObject(value)) return []
    const parts: Part[] = []
    for (const [key, field] of Object.entries(value)) {
      for (const type of this.getTypes(key)) parts.push([type, field])
    }
    return parts
  }

  getUndeclared(value: unknown): [key: string, field: unknown][] {
    if (!isObject(value)) return []
    return Object.entries(value).filter(([key]) => this.getTypes(key).length === 0)
  }

  /** The types of the field at `key`: several if it fits several index signatures, none if it isn't declared */
  getTypes(key: string): readonly Type[] {
    const { fields, indexes = [] } = this.inner
    const type = fields.get(key)
    if (type) return [type]
    return indexes.filter((index) => matchesKey(index, key)).map((index) => index.value)
  }
}

// An app that copies the fields of a `Record` would give its object another prototype
const matchesKey = (index: Index, key: string) => key !== '__proto__' && index.key.fits(key)

/** Whether the type of a field tells objects apart: `type: 'circle'` */
function isTag(type: Type): boolean {
  if (type instanceof UnionType) return type.inner.every(isTag)
  return type instanceof ConstType
}
