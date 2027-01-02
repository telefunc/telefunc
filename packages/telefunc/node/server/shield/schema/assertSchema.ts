export { ownSchema, assertSchema, isStandardSchema }

import pc from '@brillout/picocolors'
import { assertUsage } from '../../../../utils/assert.js'
import { hasProp } from '../../../../utils/hasProp.js'
import { isObjectOrFunction } from '../../../../utils/isObjectOrFunction.js'
import { isPlainObject } from '../../../../utils/isPlainObject.js'
import type { ShieldArg, StandardSchemaV1 } from './StandardSchema.js'

const SEE = 'See https://telefunc.com/shield'

/** Take the options at construction, before the caller can change them. */
function ownSchema<S extends object>(schema: S | undefined, what: string, keys: readonly string[]): S | undefined {
  if (schema === undefined) return
  assertUsage(isPlainObject(schema), `${what} schema should be an object`)
  const owned = { ...schema }
  for (const [name, field] of Object.entries(owned)) {
    assertUsage(keys.includes(name), `Unknown ${what} schema option: ${name}`)
    if (field !== undefined) assertSchema(field, `${what} schema.${name}`)
  }
  return owned
}

/** `path` says which one: `argument 0.title` */
function assertSchema(schema: unknown, path: string): asserts schema is ShieldArg {
  if (isStandardSchema(schema)) return assertVersion(schema, path)
  assertUsage(
    isPlainObject(schema),
    `[shield()] ${path} should be a schema or a plain ${pc.code('{ field: schema }')} object. ${SEE}`,
  )
  assertUsage(
    Object.getOwnPropertySymbols(schema).length === 0,
    `[shield()] ${path} has a symbol key: a ${pc.code('{ field: schema }')} object can only have string keys. ${SEE}`,
  )
  for (const [field, fieldSchema] of Object.entries(schema)) assertSchema(fieldSchema, `${path}.${field}`)
}

function isStandardSchema(thing: unknown): thing is StandardSchemaV1 {
  return isObjectOrFunction(thing) && '~standard' in thing
}

function assertVersion(schema: StandardSchemaV1, path: string): void {
  const props = schema['~standard']
  assertUsage(
    hasProp(props, 'validate', 'function'),
    `[shield()] ${path} isn't a Standard Schema V1: its ${pc.code('~standard.validate')} should be a function. ${SEE}`,
  )
  assertUsage(
    props.version === 1,
    `[shield()] ${path} isn't a Standard Schema V1: its ${pc.code('~standard.version')} should be ${pc.code('1')}. ${SEE}`,
  )
}
