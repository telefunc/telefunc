export { validateArguments, schemaIssues, pathKey }
export type { Issue, Validated }

import type { ShieldIssue } from '../../../../shared/ShieldValidationError.js'
import { getOwn } from '../../../../utils/getOwn.js'
import { isPlainObject } from '../../../../utils/isPlainObject.js'
import { isPromise } from '../../../../utils/isPromise.js'
import { mapMaybePromise } from '../../../../utils/mapMaybePromise.js'
import { setOwnProperty } from '../../../../utils/setOwnProperty.js'
import { isStandardSchema } from './assertSchema.js'
import type { ShieldArg, StandardSchemaV1 } from './StandardSchema.js'

type Issue = StandardSchemaV1.Issue & { argument?: number }
type Path = [argument: number, ...keys: string[]]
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

function validateValue(schema: ShieldArg, value: unknown, path: Path): MaybePromise<Validated<unknown>> {
  if (isStandardSchema(schema)) {
    const validation = callSchema(schema, value)
    return mapMaybePromise(validation, (result) => addPath(result, path))
  }
  if (!isPlainObject(value)) return { issues: [issueAt(path, { message: 'Expected an object' })] }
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
  path: Path,
): MaybePromise<Validated<unknown>> {
  const fields = Object.entries(schemas)
  const checks = fields.map(([field, schema]) => {
    const value = getOwn(object, field)
    return validateValue(schema, value, [...path, field])
  })
  return mapMaybePromise(waitForAll(checks), (results) => {
    const issues = collectIssues(results)
    if (issues.length > 0) return { issues }
    const output = {}
    for (const [i, [field]] of fields.entries()) {
      const value = results[i]?.value
      const isOmitted = value === undefined && !Object.hasOwn(object, field)
      if (!isOmitted) setOwnProperty(output, field, value)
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

function addPath(result: StandardSchemaV1.Result<unknown>, path: Path): Validated<unknown> {
  const { issues } = result
  if (issues === undefined) return { value: result.value }
  if (issues.length === 0) return { issues: [issueAt(path, { message: 'Validation failed' })] }
  return { issues: issues.map((issue) => issueAt(path, issue)) }
}

function issueAt([argument, ...keys]: Path, { path = [], message }: StandardSchemaV1.Issue): Issue {
  return { argument, path: [...keys, ...path], message }
}

function pathKey(segment: PropertyKey | StandardSchemaV1.PathSegment): string | number {
  if (typeof segment === 'object') segment = segment.key
  if (typeof segment === 'number' && Number.isFinite(segment)) return segment
  return String(segment)
}

/** For the caller, who knows the keys it sent. */
function schemaIssues(issues: Issue[]): ShieldIssue[] {
  return issues.flatMap(({ argument, path = [], message }) => {
    if (argument === undefined) return []
    return { argument, path: path.map(pathKey), message }
  })
}
