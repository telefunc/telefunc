export { validateArguments }
export type { Validated }

import { getOwn } from '../../../../utils/getOwn.js'
import { isPlainObject } from '../../../../utils/isPlainObject.js'
import { isPromise } from '../../../../utils/isPromise.js'
import { mapMaybePromise } from '../../../../utils/mapMaybePromise.js'
import { setOwnProperty } from '../../../../utils/setOwnProperty.js'
import { isStandardSchema } from './assertSchema.js'
import type { ShieldArg, StandardSchemaV1 } from './StandardSchema.js'

type Issue = StandardSchemaV1.Issue
/** What a schema made of a value, or why the value is refused */
type Validated<Value> = { value: Value; issues?: undefined } | { value?: undefined; issues: Issue[] }
type MaybePromise<T> = T | Promise<T>
type FieldMap = Exclude<ShieldArg, StandardSchemaV1>

/** A promise only if a schema validates asynchronously. All schemas start before the first `await`, so that each can
 *  call `getContext()`. */
function validateArguments(schemas: readonly ShieldArg[], args: unknown[]): MaybePromise<Validated<unknown[]>> {
  if (args.length > schemas.length) {
    return { issues: [{ message: `Got ${args.length} arguments, expected at most ${schemas.length}` }] }
  }
  const checks = schemas.map((schema, i) => validateValue(schema, args[i], [i]))
  return mapMaybePromise(waitForAll(checks), (results) => {
    const issues = collectIssues(results)
    if (issues.length > 0) return { issues }
    return { value: results.map(({ value }) => value) }
  })
}

function validateValue(schema: ShieldArg, value: unknown, path: PropertyKey[]): MaybePromise<Validated<unknown>> {
  if (isStandardSchema(schema)) {
    const validation = callSchema(schema, value)
    return mapMaybePromise(validation, (result) => addPath(result, path))
  }
  if (!isPlainObject(value)) return { issues: [{ message: 'Expected an object', path }] }
  return validateFields(schema, value, path)
}

// A synchronous throw must still let Promise.all() handle rejections from schemas already running.
function callSchema(schema: StandardSchemaV1, value: unknown): MaybePromise<StandardSchemaV1.Result<unknown>> {
  try {
    return schema['~standard'].validate(value)
  } catch (err) {
    return Promise.reject(err)
  }
}

/** The telefunction gets only the fields that the schemas declare. */
function validateFields(
  schemas: FieldMap,
  object: Record<string, unknown>,
  path: PropertyKey[],
): MaybePromise<Validated<unknown>> {
  const fields = Object.entries(schemas)
  const checks = fields.map(([field, schema]) => {
    const value = getOwn(object, field)
    return validateValue(schema, value, [...path, field])
  })
  return mapMaybePromise(waitForAll(checks), (results) => {
    const issues = collectIssues(results)
    if (issues.length > 0) return { issues }
    let output = object
    for (const key of Object.keys(object)) {
      if (Object.hasOwn(schemas, key)) continue
      if (output === object) output = { ...object }
      delete output[key]
    }
    for (const [i, [field]] of fields.entries()) {
      const value = results[i]?.value
      if (Object.is(value, getOwn(object, field))) continue
      if (output === object) output = { ...object }
      setOwnProperty(output, field, value)
    }
    return { value: output }
  })
}

function collectIssues(results: Validated<unknown>[]): Issue[] {
  return results.flatMap(({ issues = [] }) => issues)
}

function waitForAll<Result>(results: MaybePromise<Result>[]): MaybePromise<Result[]> {
  if (isSync(results)) return results
  return Promise.all(results)
}

function isSync<Result>(results: MaybePromise<Result>[]): results is Result[] {
  return !results.some(isPromise)
}

function addPath(result: StandardSchemaV1.Result<unknown>, path: PropertyKey[]): Validated<unknown> {
  const { issues } = result
  if (issues === undefined) return { value: result.value }
  if (issues.length === 0) return { issues: [{ message: 'Validation failed', path }] }
  return { issues: issues.map((issue) => ({ message: issue.message, path: [...path, ...(issue.path ?? [])] })) }
}
