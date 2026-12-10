export { validateArguments }
export { assertShieldArg }
export { isStandardSchema }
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
type FieldMap = { readonly [field: string]: ShieldArg }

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
      hasProp(props, 'validate', 'function') && props.version === 1,
      `[shield()] ${path} isn't a Standard Schema V1: its ${pc.code('~standard.validate')} should be a function. See https://telefunc.com/shield`,
    )
    return
  }
  assertUsage(
    isPlainObject(shieldArg),
    `[shield()] ${path} should be a schema or a plain ${pc.code('{ field: schema }')} object. See https://telefunc.com/shield`,
  )
  for (const field of Object.keys(shieldArg)) assertShieldArg(shieldArg[field], `${path}.${field}`)
}

/** Returns the parsed arguments, or why they are invalid; a promise only if a schema validates asynchronously. Every validator starts before the first await, so each can read getContext(). */
function validateArguments(
  shieldArgs: readonly ShieldArg[],
  args: unknown[],
): unknown[] | string | Promise<unknown[] | string> {
  if (args.length > shieldArgs.length) return `Expected at most ${shieldArgs.length} arguments, got ${args.length}`
  const results = startAll(shieldArgs, (shieldArg, i) => validateValue(shieldArg, args[i], [i]))
  return isPromise(results) ? finishArguments(results) : collectArguments(results)
}
async function finishArguments(results: Promise<Validated<unknown>[]>): Promise<unknown[] | string> {
  return collectArguments(await results)
}
function collectArguments(results: Validated<unknown>[]): unknown[] | string {
  const issues = collectIssues(results)
  if (issues.length > 0) return formatIssues(issues)
  return results.map((result) => result.value)
}

function validateValue(
  shieldArg: ShieldArg,
  input: unknown,
  path: PropertyKey[],
): Validated<unknown> | Promise<Validated<unknown>> {
  if (isStandardSchema(shieldArg)) {
    const result = shieldArg['~standard'].validate(input)
    return isPromise(result) ? prefixIssuesAsync(result, path) : prefixIssues(result, path)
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
  if (isPromise(results)) return finishFieldMap(fields, present, results)
  return collectFieldMap(fields, present, results)
}
async function finishFieldMap(
  fields: string[],
  present: boolean[],
  results: Promise<Validated<unknown>[]>,
): Promise<Validated<unknown>> {
  return collectFieldMap(fields, present, await results)
}
function collectFieldMap(fields: string[], present: boolean[], results: Validated<unknown>[]): Validated<unknown> {
  const issues = collectIssues(results)
  if (issues.length > 0) return { issues }
  const output: Record<string, unknown> = {}
  for (let i = 0; i < fields.length; i++) {
    const field = fields[i]!
    const value = results[i]!.value
    if (value !== undefined || present[i]) {
      output[field] = value
    }
  }
  return { value: output }
}

function collectIssues(results: Validated<unknown>[]): Issue[] {
  const issues: Issue[] = []
  for (const result of results) {
    if (result.issues) issues.push(...result.issues)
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
async function prefixIssuesAsync(
  result: Promise<StandardSchemaV1.Result<unknown>>,
  path: PropertyKey[],
): Promise<Validated<unknown>> {
  return prefixIssues(await result, path)
}

function formatIssues(issues: Issue[]): string {
  return issues.map(formatIssue).join('; ')
}
function formatIssue({ message, path = [] }: Issue): string {
  if (path.length === 0) return message
  const keys = path.map((segment) => String(typeof segment === 'object' ? segment.key : segment))
  return `${keys.join('.')}: ${message}`
}
