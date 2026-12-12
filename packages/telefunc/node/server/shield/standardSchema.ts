export { validateArguments }
export { assertShieldArg }
export { isStandardSchema }
export { mapMaybePromise }
export { pickFields }
export { setField }
export type { StandardSchemaV1, ShieldArg, InferInputs, InferOutput, InferOutputs, OptionalUndefined }

import { assertUsage } from '../../../utils/assert.js'
import { hasProp } from '../../../utils/hasProp.js'
import { isObjectOrFunction } from '../../../utils/isObjectOrFunction.js'
import { isPlainObject } from '../../../utils/isPlainObject.js'
import { isPromise } from '../../../utils/isPromise.js'
import pc from '@brillout/picocolors'

/** The part of the Standard Schema spec that Telefunc uses, see https://standardschema.dev */
interface StandardSchemaV1<Input = unknown, Output = Input> {
  readonly '~standard': StandardSchemaV1.Props<Input, Output>
}
declare namespace StandardSchemaV1 {
  interface Props<Input = unknown, Output = Input> {
    readonly version: 1
    readonly vendor: string
    readonly validate: (value: unknown) => Result<Output> | Promise<Result<Output>>
    readonly types?: Types<Input, Output> | undefined
  }
  type Result<Output> = SuccessResult<Output> | FailureResult
  interface SuccessResult<Output> {
    readonly value: Output
    readonly issues?: undefined
  }
  interface FailureResult {
    readonly issues: ReadonlyArray<Issue>
  }
  interface Issue {
    readonly message: string
    readonly path?: ReadonlyArray<PropertyKey | PathSegment> | undefined
  }
  interface PathSegment {
    readonly key: PropertyKey
  }
  interface Types<Input = unknown, Output = Input> {
    readonly input: Input
    readonly output: Output
  }
  type InferInput<Schema extends StandardSchemaV1> = NonNullable<Schema['~standard']['types']>['input']
  type InferOutput<Schema extends StandardSchemaV1> = NonNullable<Schema['~standard']['types']>['output']
}

/** A schema, or a plain `{ field: schema }` object whose values are schemas or such objects. */
type ShieldArg = StandardSchemaV1 | FieldMap
// The wire format only carries string fields
type FieldMap = { readonly [field: string]: ShieldArg; readonly [field: symbol]: never }

type InferInput<Arg> = Arg extends StandardSchemaV1
  ? StandardSchemaV1.InferInput<Arg>
  : Arg extends FieldMap
    ? OptionalUndefined<{ -readonly [Field in keyof Arg]: InferInput<Arg[Field]> }>
    : never
type InferOutput<Arg> = Arg extends StandardSchemaV1
  ? StandardSchemaV1.InferOutput<Arg>
  : Arg extends FieldMap
    ? OptionalUndefined<{ -readonly [Field in keyof Arg]: InferOutput<Arg[Field]> }>
    : never

/** The parameters a caller passes: trailing ones whose schema accepts `undefined` are optional. */
type InferInputs<Args extends readonly ShieldArg[]> = TrailingOptional<{
  -readonly [I in keyof Args]: InferInput<Args[I]>
}>
/** The parameters the telefunction receives: what the schemas parsed. */
type InferOutputs<Args extends readonly ShieldArg[]> = { -readonly [I in keyof Args]: InferOutput<Args[I]> }

type Simplify<T> = { [K in keyof T]: T[K] } & {}
type UndefinedKeys<T> = { [K in keyof T]-?: undefined extends T[K] ? K : never }[keyof T]
// A field whose type accepts `undefined` may be omitted
type OptionalUndefined<T, Keys extends keyof T = UndefinedKeys<T>> = Simplify<Omit<T, Keys> & { [K in Keys]?: T[K] }>
type AllAcceptUndefined<T extends readonly unknown[]> = { [K in keyof T]: undefined } extends T ? true : false
type TrailingOptional<T extends readonly unknown[], Leading extends unknown[] = []> = T extends readonly [
  infer Head,
  ...infer Rest,
]
  ? AllAcceptUndefined<T> extends true
    ? [...Leading, ...Partial<T>]
    : TrailingOptional<Rest, [...Leading, Head]>
  : [...Leading, ...T]

type Issue = StandardSchemaV1.Issue
type Validated<Value> = { value: Value; issues?: undefined } | { value?: undefined; issues: Issue[] }

function isStandardSchema(thing: unknown): thing is StandardSchemaV1 {
  return isObjectOrFunction(thing) && '~standard' in thing
}

function assertShieldArg(shieldArg: unknown, path: string): asserts shieldArg is ShieldArg {
  if (isStandardSchema(shieldArg)) {
    const props = shieldArg['~standard']
    assertUsage(
      hasProp(props, 'validate', 'function'),
      `[shield()] ${path} isn't a Standard Schema V1: its ${pc.code('~standard.validate')} should be a function. See https://telefunc.com/shield`,
    )
    assertUsage(
      props.version === 1,
      `[shield()] ${path} isn't a Standard Schema V1: its ${pc.code('~standard.version')} should be ${pc.code('1')}. See https://telefunc.com/shield`,
    )
    return
  }
  assertUsage(
    isPlainObject(shieldArg),
    `[shield()] ${path} should be a schema or a plain ${pc.code('{ field: schema }')} object. See https://telefunc.com/shield`,
  )
  assertUsage(
    Object.getOwnPropertySymbols(shieldArg).length === 0,
    `[shield()] ${path} has a symbol key: a ${pc.code('{ field: schema }')} object can only have string keys. See https://telefunc.com/shield`,
  )
  for (const field of Object.keys(shieldArg)) assertShieldArg(shieldArg[field], `${path}.${field}`)
}

/** Returns the parsed arguments, or why they are invalid; a promise only if a schema validates asynchronously. Every validator starts before the first await, so each can read getContext(). */
function validateArguments(
  shieldArgs: readonly ShieldArg[],
  args: unknown[],
): unknown[] | string | Promise<unknown[] | string> {
  if (args.length > shieldArgs.length) {
    return `Expected at most ${shieldArgs.length} argument${shieldArgs.length === 1 ? '' : 's'}, got ${args.length}`
  }
  const results = startAll(shieldArgs, (shieldArg, i) => validateValue(shieldArg, args[i], [i]))
  return mapMaybePromise(results, collectArguments)
}
function collectArguments(results: Validated<unknown>[]): unknown[] | string {
  const issues = collectIssues(results)
  if (issues.length > 0) return issues.map(formatIssue).join('; ')
  return results.map((result) => result.value)
}

function validateValue(
  shieldArg: ShieldArg,
  input: unknown,
  path: PropertyKey[],
): Validated<unknown> | Promise<Validated<unknown>> {
  if (isStandardSchema(shieldArg)) {
    return mapMaybePromise(shieldArg['~standard'].validate(input), (result) => prefixIssues(result, path))
  }
  if (!isPlainObject(input)) return { issues: [{ message: 'Expected an object', path }] }
  return validateFieldMap(shieldArg, input, path)
}

// Fields the schema doesn't declare are dropped: the telefunction only sees declared fields
function validateFieldMap(
  fieldMap: FieldMap,
  input: Record<string, unknown>,
  path: PropertyKey[],
): Validated<unknown> | Promise<Validated<unknown>> {
  const fields = Object.keys(fieldMap)
  const present = fields.map((field) => Object.hasOwn(input, field))
  const results = startAll(fields, (field, i) =>
    validateValue(fieldMap[field]!, present[i] ? input[field] : undefined, [...path, field]),
  )
  return mapMaybePromise(results, (validated) => collectFieldMap(fields, present, validated))
}
function collectFieldMap(fields: string[], present: boolean[], results: Validated<unknown>[]): Validated<unknown> {
  const issues = collectIssues(results)
  if (issues.length > 0) return { issues }
  const values = results.map((result) => result.value)
  return { value: pickFields(fields, present, values) }
}

/** A new object with only `fields`, set to `values`; a field the input lacks is set only if it has a value or hides an inherited one */
function pickFields(fields: string[], present: boolean[], values: unknown[]): Record<string, unknown> {
  const output: Record<string, unknown> = {}
  for (let i = 0; i < fields.length; i++) {
    const field = fields[i]!
    const value = values[i]
    // An omitted field named like an `Object.prototype` property (e.g. `constructor`) is `undefined`, not the inherited value
    if (value !== undefined || present[i] || field in output) setField(output, field, value)
  }
  return output
}
// Unlike `output[field] = value`, a `__proto__` field is a property, not the prototype
function setField(output: Record<string, unknown>, field: string, value: unknown): void {
  Object.defineProperty(output, field, { value, enumerable: true, writable: true, configurable: true })
}

function collectIssues(results: Validated<unknown>[]): Issue[] {
  const issues: Issue[] = []
  for (const result of results) {
    // Spreading a long list of issues into arguments overflows the call stack
    if (result.issues) for (const issue of result.issues) issues.push(issue)
  }
  return issues
}

/** Calls `fn` on every item, then returns the results; a promise of them if one of them is a promise. */
function startAll<Item, Result>(
  items: readonly Item[],
  fn: (item: Item, i: number) => Result | Promise<Result>,
): Result[] | Promise<Result[]> {
  const results: (Result | Promise<Result>)[] = []
  let hasPromise = false
  try {
    for (let i = 0; i < items.length; i++) {
      const result = fn(items[i]!, i)
      if (isPromise(result)) hasPromise = true
      results.push(result)
    }
  } catch (err) {
    // Settle the earlier async validators so that none leaks as an unhandled rejection
    if (hasPromise) void Promise.allSettled(results)
    throw err
  }
  return hasPromise ? Promise.all(results) : (results as Result[])
}

function prefixIssues(result: StandardSchemaV1.Result<unknown>, path: PropertyKey[]): Validated<unknown> {
  if (result.issues === undefined) return { value: result.value }
  if (result.issues.length === 0) return { issues: [{ message: 'Validation failed', path }] }
  return { issues: result.issues.map((issue) => ({ message: issue.message, path: [...path, ...(issue.path ?? [])] })) }
}

// Calls `fn` right away on a value that isn't a promise, so a synchronous validation stays synchronous
function mapMaybePromise<T, R>(value: T | Promise<T>, fn: (value: T) => R): R | Promise<R> {
  return isPromise(value) ? (value as Promise<T>).then(fn) : fn(value as T)
}

function formatIssue({ message, path = [] }: Issue): string {
  if (path.length === 0) return message
  const keys = path.map((segment) => String(typeof segment === 'object' ? segment.key : segment))
  return `${keys.join('.')}: ${message}`
}
