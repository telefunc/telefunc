export { ObjectType }

import { isPlainObject } from '../../../../utils/isPlainObject.js'
import { setOwnProperty } from '../../../../utils/setOwnProperty.js'
import { ConstType } from './scalars.js'
import { CompoundType, type Type } from './Type.js'
import { UnionType } from './UnionType.js'
import { DROPPED, REFUSED, type Walk } from './Walk.js'

type ObjectParts = {
  fields: ReadonlyMap<string, Type>
  /** The fields that an object may have beside the declared ones: ``{ [key: `data-${string}`]: number }`` */
  indexes?: readonly Index[]
}
type Index = { key: Type; value: Type }
type PlainObject = Record<string, unknown>

class ObjectType extends CompoundType<ObjectParts> {
  readonly name = 'object'
  private tags: [key: string, type: Type][] | undefined

  fits(value: unknown): boolean {
    if (!isPlainObject(value)) return false
    this.tags ??= [...this.parts.fields].filter(([, type]) => isTag(type))
    return this.tags.every(([key, type]) => type.fits(getOwn(value, key)))
  }

  read(value: unknown, walk: Walk): unknown {
    if (!isPlainObject(value)) return walk.refuse(value, this)
    const { fields } = this.parts
    let output = value
    let present = 0
    for (const [key, type] of fields) {
      if (Object.hasOwn(value, key)) present++
      const read = type.read(getOwn(value, key), walk)
      if (read === REFUSED) return walk.refuseAt(key)
      // An omitted `constructor` reads as `undefined`, not as the inherited one
      if (!Object.is(read, value[key])) output = change(value, output, key, read)
    }
    const keys = Object.keys(value)
    if (keys.length === present) return output
    for (const key of keys) {
      if (fields.has(key)) continue
      const read = this.readOther(key, value[key], walk)
      if (read === REFUSED) return walk.refuseAtSentKey(key)
      if (!Object.is(read, value[key])) output = change(value, output, key, read)
    }
    return output
  }

  inside(_value: object, key: string): readonly Type[] {
    const type = this.parts.fields.get(key)
    if (type) return [type]
    return this.getIndexed(key)
  }

  private readOther(key: string, field: unknown, walk: Walk): unknown {
    const types = this.getIndexed(key)
    const [type] = types
    if (!type) return walk.readUndeclared(this, key, field)
    if (types.length === 1) return type.read(field, walk)
    let read = field
    for (const type of types) {
      const input = read
      read = walk.once(type, input, () => walk.try(type, input))
      if (read === REFUSED) break
    }
    return read
  }

  private getIndexed(key: string): Type[] {
    const { indexes = [] } = this.parts
    return indexes.filter((index) => index.key.fits(key)).map((index) => index.value)
  }
}

/** Whether the type of a field tells objects apart: `type: 'circle'` */
function isTag(type: Type): boolean {
  if (type instanceof UnionType) return type.parts.every(isTag)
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
