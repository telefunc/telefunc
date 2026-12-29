export { builtin, BuiltinShield, addPackageType }

import pc from '@brillout/picocolors'
import { assertUsage } from '../../../utils/assert.js'
import { getGlobalObject } from '../../../utils/getGlobalObject.js'
import { isPlainObject } from '../../../utils/isPlainObject.js'
import { setOwnProperty } from '../../../utils/setOwnProperty.js'
import { assertSchema, isStandardSchema } from './schema/assertSchema.js'
import type { OptionalUndefined, StandardSchemaV1 } from './schema/StandardSchema.js'
import { CollectionType } from './types/CollectionType.js'
import { ListType } from './types/ListType.js'
import { ObjectType } from './types/ObjectType.js'
import { dropUndeclared, readValue } from './types/readValue.js'
import { Mismatch } from './types/Mismatch.js'
import { ConstType, packageTypes, ScalarType, scalars, type Constant } from './types/scalars.js'
import type { Type } from './types/Type.js'
import { UnionType } from './types/UnionType.js'

/** A `shield.type.*` validator. As a Standard Schema, it leaves out the fields that it doesn't declare. */
class BuiltinShield<T> implements StandardSchemaV1<T, T> {
  readonly '~standard': StandardSchemaV1.Props<T, T>

  constructor(readonly type: Type) {
    this['~standard'] = {
      version: 1,
      vendor: 'telefunc',
      validate: (value) => {
        const read = readValue(type, value, dropUndeclared)
        if (read instanceof Mismatch) return { issues: [read.toIssue()] }
        return { value: read as T }
      },
    }
  }
}

/** What `shield.type`'s combinators take: `shield.type.*` validators, and `{ field: validator }` objects of them */
type BuiltinArg = BuiltinShield<unknown> | BuiltinRecord
type BuiltinRecord = { readonly [field: string]: BuiltinArg; readonly [field: symbol]: never }
type Unwrap<T> = T extends BuiltinShield<infer Value>
  ? Value
  : T extends readonly unknown[]
    ? { [K in keyof T]: Unwrap<T[K]> }
    : T extends Record<string, unknown>
      ? OptionalUndefined<{ -readonly [K in keyof T]: Unwrap<T[K]> }>
      : never

const core = {
  string: new BuiltinShield<string>(scalars.string),
  number: new BuiltinShield<number>(scalars.number),
  boolean: new BuiltinShield<boolean>(scalars.boolean),
  bigint: new BuiltinShield<bigint>(scalars.bigint),
  date: new BuiltinShield<Date>(scalars.date),
  regExp: new BuiltinShield<RegExp>(scalars.regExp),
  uint8Array: new BuiltinShield<Uint8Array>(scalars.uint8Array),
  file: new BuiltinShield<File>(scalars.file),
  blob: new BuiltinShield<Blob>(scalars.blob),
  readableStream: new BuiltinShield<ReadableStream>(scalars.readableStream),
  function: new BuiltinShield<Function>(scalars.function),
  any: new BuiltinShield<any>(scalars.any),
  never: new BuiltinShield<never>(scalars.never),
  const: <const T extends Constant>(value: T) => new BuiltinShield<T>(new ConstType(value)),
  array: <T extends BuiltinArg>(item: T) => {
    const rest = toType(item, 'array() argument')
    return new BuiltinShield<Unwrap<T>[]>(new ListType(() => ({ first: [], rest })))
  },
  tuple: <T extends BuiltinArg[]>(...items: T) => {
    const first = items.map((item, i) => toType(item, `tuple() argument ${i}`))
    return new BuiltinShield<Unwrap<T>>(new ListType(() => ({ first })))
  },
  map: <K extends BuiltinArg, V extends BuiltinArg>(key: K, value: V) => {
    const first = [toType(key, 'map() argument 0'), toType(value, 'map() argument 1')]
    const item = new ListType(() => ({ first }))
    return new BuiltinShield<Map<Unwrap<K>, Unwrap<V>>>(new CollectionType(Map, () => item))
  },
  set: <T extends BuiltinArg>(item: T) => {
    const type = toType(item, 'set() argument')
    return new BuiltinShield<Set<Unwrap<T>>>(new CollectionType(Set, () => type))
  },
  /** `Record<string, T>` */
  object: <T extends BuiltinArg>(value: T) => {
    const index = { key: scalars.string, value: toType(value, 'object() argument') }
    const type = new ObjectType(() => ({ fields: new Map(), indexes: [index] }))
    return new BuiltinShield<Record<string, Unwrap<T>>>(type)
  },
  or: <T extends BuiltinArg[]>(...members: T) => {
    const types = members.map((member, i) => toType(member, `or() argument ${i}`))
    return new BuiltinShield<Unwrap<T[number]>>(new UnionType(() => types))
  },
  optional: <T extends BuiltinArg>(type: T) => {
    return new BuiltinShield<Unwrap<T> | undefined>(orElse('optional', type, scalars.undefined))
  },
  nullable: <T extends BuiltinArg>(type: T) => {
    return new BuiltinShield<Unwrap<T> | null>(orElse('nullable', type, scalars.null))
  },
}

/** Packages add their types: `declare global { namespace Telefunc { interface ShieldTypeMap { foo: Foo } } }` */
declare global {
  namespace Telefunc {
    interface ShieldTypeMap {}
  }
}

type PackageShields = { [K in keyof Telefunc.ShieldTypeMap]: BuiltinShield<Telefunc.ShieldTypeMap[K]> }
type Builtin = { builtin: typeof core & PackageShields; addPackageType: typeof addType }

function addType(name: string, fits: Type['fits']): void {
  packageTypes.set(name, fits)
  setOwnProperty(core, name, new BuiltinShield(new ScalarType(name, fits)))
}

// Global, as a package that shares its schemas can load another copy of this file than the app that combines them
const { builtin, addPackageType } = getGlobalObject<Builtin>('shield/builtin.ts', {
  builtin: core,
  addPackageType: addType,
})

function orElse(combinator: string, arg: BuiltinArg, other: Type): UnionType {
  const type = toType(arg, `${combinator}() argument`)
  return new UnionType(() => [type, other])
}

/** `path` says which one, for the user who passed something else: `array() argument.title` */
function toType(arg: unknown, path: string): Type {
  if (arg instanceof BuiltinShield) return arg.type
  assertUsage(
    isPlainObject(arg) && !isStandardSchema(arg),
    `[shield.type] The ${path} should be a ${pc.code('shield.type.*')} validator or a plain ${pc.code('{ field: validator }')} object of them. See https://telefunc.com/shield`,
  )
  assertSchema(arg, path)
  const fields = Object.entries(arg).map(([key, field]): [string, Type] => [key, toType(field, `${path}.${key}`)])
  return new ObjectType(() => ({ fields: new Map(fields) }))
}
