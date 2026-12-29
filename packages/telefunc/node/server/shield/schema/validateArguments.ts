export { validateArguments }
export type { Validated }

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

/** A promise only if a schema validates asynchronously. All schemas start before the first `await`, so that each can call
 *  `getContext()`. */
function validateArguments(schemas: readonly ShieldArg[], args: unknown[]): MaybePromise<Validated<unknown[]>> {
  if (args.length > schemas.length) {
    return { issues: [{ message: `Got ${args.length} arguments, expected at most ${schemas.length}` }] }
  }
  const results = startAll(schemas, (schema, i) => validateValue(schema, args[i], [i]))
  return mapMaybePromise(results, (results) => {
    const issues = collectIssues(results)
    if (issues.length > 0) return { issues }
    return { value: results.map(({ value }) => value) }
  })
}

function validateValue(schema: ShieldArg, value: unknown, path: PropertyKey[]): MaybePromise<Validated<unknown>> {
  if (isStandardSchema(schema)) {
    return mapMaybePromise(schema['~standard'].validate(value), (result) => addPath(result, path))
  }
  if (!isPlainObject(value)) return { issues: [{ message: 'Expected an object', path }] }
  return validateFields(schema, value, path)
}

/** The telefunction gets only the fields that the schemas declare. */
function validateFields(
  schemas: FieldMap,
  object: Record<string, unknown>,
  path: PropertyKey[],
): MaybePromise<Validated<unknown>> {
  const fields = Object.entries(schemas)
  // What's read before an asynchronous schema ends is what the telefunction gets
  const sent = new Set(fields.map(([field]) => field).filter((field) => Object.hasOwn(object, field)))
  const results = startAll(fields, ([field, schema]) => {
    let value: unknown
    if (sent.has(field)) value = object[field]
    return validateValue(schema, value, [...path, field])
  })
  return mapMaybePromise(results, (results) => {
    const issues = collectIssues(results)
    if (issues.length > 0) return { issues }
    const output = {}
    for (const [i, [field]] of fields.entries()) setField(output, field, results[i]?.value, sent.has(field))
    return { value: output }
  })
}

/** An omitted field stays omitted, unless `output` inherits one of that name: `constructor` is then `undefined`. */
function setField(output: object, field: string, value: unknown, isSent: boolean): void {
  if (value === undefined && !isSent && !(field in output)) return
  setOwnProperty(output, field, value)
}

function collectIssues(results: Validated<unknown>[]): Issue[] {
  return results.flatMap(({ issues = [] }) => issues)
}

/** Calls `start()` for each item before it waits for any. */
function startAll<Item, Result>(
  items: readonly Item[],
  start: (item: Item, i: number) => MaybePromise<Result>,
): MaybePromise<Result[]> {
  const results: MaybePromise<Result>[] = []
  try {
    for (const [i, item] of items.entries()) results.push(start(item, i))
  } catch (err) {
    // The rejections of those that started are handled
    void Promise.allSettled(results)
    throw err
  }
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
