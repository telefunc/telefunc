export { ObjectType }

import { isObject } from '../../../../utils/isObject.js'
import { isPlainObject } from '../../../../utils/isPlainObject.js'
import { setOwnProperty } from '../../../../utils/setOwnProperty.js'
import { DROPPED, type Check } from './Check.js'
import { Refusal } from './Refusal.js'
import { ConstType } from './scalars.js'
import { CompoundType, type Part, type Type } from './Type.js'
import { UnionType } from './UnionType.js'

type ObjectTypes = {
  fields: ReadonlyMap<string, Type>
  /** The fields that an object may have beside the declared ones: ``{ [key: `data-${string}`]: number }`` */
  indexes?: readonly Index[]
}
type Index = { key: Type; value: Type }
type PlainObject = Record<string, unknown>

class ObjectType extends CompoundType<ObjectTypes> {
  readonly name = 'object'
  private tags: [key: string, type: Type][] | undefined

  fits(value: unknown): boolean {
    if (!isPlainObject(value)) return false
    this.tags ??= [...this.inner.fields].filter(([, type]) => isTag(type))
    return this.tags.every(([key, type]) => type.fits(getOwn(value, key)))
  }

  read(value: unknown, check: Check): unknown {
    if (!isPlainObject(value)) return new Refusal(value, this)
    const { fields } = this.inner
    let output = value
    for (const [key, type] of fields) {
      const read = type.read(getOwn(value, key), check)
      if (read instanceof Refusal) return read.at(key)
      if (!Object.is(read, value[key])) output = change(value, output, key, read)
    }
    for (const key of Object.keys(value)) {
      if (fields.has(key)) continue
      const read = this.readOther(key, value[key], check)
      if (read instanceof Refusal) return read.atUnknownKey(key)
      if (!Object.is(read, value[key])) output = change(value, output, key, read)
    }
    return output
  }

  getParts(value: unknown): Part[] {
    if (!isObject(value)) return []
    return Object.entries(value).flatMap(([key, field]) => this.getTypes(key).map((type): Part => [type, field]))
  }

  getUndeclared(value: unknown): [key: string, field: unknown][] {
    if (!isObject(value)) return []
    return Object.entries(value).filter(([key]) => this.getTypes(key).length === 0)
  }

  /** A field that `fields` don't declare: it's of all index signatures that its key fits. */
  private readOther(key: string, field: unknown, check: Check): unknown {
    const [type, ...others] = this.getTypes(key)
    if (!type) return check.readUndeclared(this, key, field)
    const refusing = others.find((other) => !check.accepts(other, field))
    if (refusing) return new Refusal(field, refusing)
    return type.read(field, check)
  }

  private getTypes(key: string): readonly Type[] {
    const { fields, indexes = [] } = this.inner
    const type = fields.get(key)
    if (type) return [type]
    // An app that copies the fields of a `Record` would change the prototype
    if (key === '__proto__') return []
    return indexes.filter((index) => index.key.fits(key)).map((index) => index.value)
  }
}

/** Whether the type of a field tells objects apart: `type: 'circle'` */
function isTag(type: Type): boolean {
  if (type instanceof UnionType) return type.inner.every(isTag)
  return type instanceof ConstType
}

function getOwn(object: PlainObject, key: string): unknown {
  if (Object.hasOwn(object, key)) return object[key]
  return undefined
}

/** `output`, a copy of `value` from the first change on, with `field` at `key` */
function change(value: PlainObject, output: PlainObject, key: string, field: unknown): PlainObject {
  if (output === value) output = { ...value }
  if (field === DROPPED) delete output[key]
  else setOwnProperty(output, key, field)
  return output
}
