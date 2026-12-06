export { validateArguments }
export { validateArgumentsSyncOrAsync }
export { assertShieldArg }
export { isStandardSchema }
export { formatIssues }
export type { StandardSchemaV1, ShieldArg, InferInputs, InferOutputs, OptionalUndefined }

import { assertUsage } from '../../../utils/assert.js'
import { hasProp } from '../../../utils/hasProp.js'
import { isObjectOrFunction } from '../../../utils/isObjectOrFunction.js'
import { isPlainObject } from '../../../utils/isPlainObject.js'
import { isCallable } from '../../../utils/isCallable.js'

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
type OptionalUndefined<T> = Simplify<
  { [K in Exclude<keyof T, UndefinedKeys<T>>]: T[K] } & { [K in UndefinedKeys<T>]?: T[K] }
>
type AllAcceptUndefined<T extends readonly unknown[]> = T extends readonly [infer Head, ...infer Rest]
  ? undefined extends Head
    ? AllAcceptUndefined<Rest>
    : false
  : true
type TrailingOptional<T extends readonly unknown[], Leading extends unknown[] = []> = T extends readonly [
  infer Head,
  ...infer Rest,
]
  ? AllAcceptUndefined<T> extends true
    ? [...Leading, ...Partial<T>]
    : TrailingOptional<Rest, [...Leading, Head]>
  : Leading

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
      `[shield()] ${path} isn't a Standard Schema V1: its \`~standard.validate\` should be a function. See https://telefunc.com/shield`,
    )
    return
  }
  assertUsage(
    isPlainObject(shieldArg),
    `[shield()] ${path} should be a schema or a plain \`{ field: schema }\` object. See https://telefunc.com/shield`,
  )
  assertUsage(
    Object.getOwnPropertySymbols(shieldArg).length === 0,
    `[shield()] ${path} should have string keys only. See https://telefunc.com/shield`,
  )
  for (const field of Object.keys(shieldArg)) assertShieldArg(shieldArg[field], `${path}.${field}`)
}

async function validateArguments(shieldArgs: readonly ShieldArg[], args: unknown[]): Promise<Validated<unknown[]>> {
  return validateArgumentsSyncOrAsync(shieldArgs, args)
}

/** Every validator starts synchronously, so each can read getContext(). */
function validateArgumentsSyncOrAsync(
  shieldArgs: readonly ShieldArg[],
  args: unknown[],
): Validated<unknown[]> | Promise<Validated<unknown[]>> {
  if (args.length > shieldArgs.length) {
    return { issues: [{ message: `Expected at most ${shieldArgs.length} arguments, got ${args.length}` }] }
  }
  return validateValues(
    shieldArgs,
    (shieldArg, i) => validateValue(shieldArg, args[i], [i]),
    (results) => results.map((result) => result.value),
  )
}

function validateValue(
  shieldArg: ShieldArg,
  input: unknown,
  path: PropertyKey[],
): Validated<unknown> | Promise<Validated<unknown>> {
  if (isStandardSchema(shieldArg)) {
    const result = shieldArg['~standard'].validate(input)
    return isThenable(result)
      ? Promise.resolve(result).then((settled) => prefixIssues(settled, path))
      : prefixIssues(result, path)
  }
  if (!isPlainObject(input)) return { issues: [{ message: 'Expected an object', path }] }
  // Fields the schema doesn't declare are dropped: the telefunction only sees declared fields
  const fields = Object.keys(shieldArg)
  return validateValues(
    fields,
    (field) =>
      validateValue(shieldArg[field]!, Object.hasOwn(input, field) ? input[field] : undefined, [...path, field]),
    (results) => {
      const value = {}
      results.forEach((result, i) => {
        const field = fields[i]!
        if (result.value === undefined && !Object.hasOwn(input, field)) return
        // Unlike `value[field] = ...`, a field named `__proto__` becomes an own property, not the prototype
        Object.defineProperty(value, field, {
          value: result.value,
          enumerable: true,
          writable: true,
          configurable: true,
        })
      })
      return value
    },
  )
}

function validateValues<Item, Value>(
  items: readonly Item[],
  validate: (item: Item, index: number) => Validated<unknown> | Promise<Validated<unknown>>,
  collect: (results: Validated<unknown>[]) => Value,
): Validated<Value> | Promise<Validated<Value>> {
  const pending = items.map((item, index) => {
    try {
      return validate(item, index)
    } catch (error) {
      return Promise.reject(error)
    }
  })
  function combine(results: Validated<unknown>[]): Validated<Value> {
    const issues = results.flatMap((result) => result.issues ?? [])
    return issues.length > 0 ? { issues } : { value: collect(results) }
  }
  if (pending.every((result): result is Validated<unknown> => !isThenable(result))) return combine(pending)
  return Promise.all(pending).then(combine)
}

function isThenable(value: unknown): value is PromiseLike<unknown> {
  return isObjectOrFunction(value) && 'then' in value && isCallable(value.then)
}

function prefixIssues(result: StandardSchemaV1.Result<unknown>, path: PropertyKey[]): Validated<unknown> {
  if (result.issues === undefined) return { value: result.value }
  if (result.issues.length === 0) return { issues: [{ message: 'Validation failed', path }] }
  return { issues: result.issues.map((issue) => ({ message: issue.message, path: [...path, ...(issue.path ?? [])] })) }
}

function formatIssues(issues: Issue[]): string {
  return issues
    .map(({ message, path = [] }) => {
      const keys = path.map((segment) => String(typeof segment === 'object' ? segment.key : segment))
      return keys.length > 0 ? `${keys.join('.')}: ${message}` : message
    })
    .join('; ')
}
