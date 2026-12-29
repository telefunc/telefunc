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
    const { fields } = this.inner
    for (const [key, type] of fields) {
      const refusal = type.check(getOwn(value, key), check)
      if (refusal) return refusal.at(key)
    }
    for (const key of Object.keys(value)) {
      if (fields.has(key)) continue
      const types = this.getTypes(key)
      if (types.length === 0) check.foundUndeclared = true
      const refusing = types.find((type) => !check.accepts(type, value[key]))
      const refusal = refusing?.check(value[key], check)
      if (refusal) return refusal.atUnknownKey(key)
    }
    return undefined
  }

  getParts(value: unknown): Part[] {
    if (!isObject(value)) return []
    return Object.entries(value).flatMap(([key, field]) => this.getTypes(key).map((type): Part => [type, field]))
  }

  getUndeclared(value: unknown): [key: string, field: unknown][] {
    if (!isObject(value)) return []
    return Object.entries(value).filter(([key]) => this.getTypes(key).length === 0)
  }

  /** The types of the field at `key`: several if it fits several index signatures, none if it isn't declared */
  getTypes(key: string): readonly Type[] {
    const { fields, indexes } = this.inner
    const type = fields.get(key)
    if (type) return [type]
    // An app that copies the fields of a `Record` would give its object another prototype
    if (!indexes || key === '__proto__') return []
    return indexes.filter((index) => index.key.fits(key)).map((index) => index.value)
  }
}

/** Whether the type of a field tells objects apart: `type: 'circle'` */
function isTag(type: Type): boolean {
  if (type instanceof UnionType) return type.inner.every(isTag)
  return type instanceof ConstType
}
