export { shield }
export { getShieldWrapper }
export { __applyShield }
export { shieldIsMissing }
export { shieldApply }
export { shieldToHumandReadable }
export { registerShieldType }
export { verifyOuter }
export { shieldKey }
export { logShieldError }
export { buildShieldValidators }
export { __applyReturnShields, __applyArgumentShields, resolveReturnShields, getArgumentShields }
export type { ShieldValidator, ShieldValidators, ValueShields, ShieldLogConfig, ShieldValidatorCtx }
export type { BuiltinShield, BuiltinTuple }

import { formatTelefuncId } from '../../shared/TelefuncId.js'
import { assert, assertUsage, assertWarning } from '../../utils/assert.js'
import { isAsyncGenerator } from '../../utils/isAsyncGenerator.js'
import { isCallable } from '../../utils/isCallable.js'
import { isObjectOrFunction } from '../../utils/isObjectOrFunction.js'
import { isPlainObject } from '../../utils/isPlainObject.js'
import { isProduction } from '../../utils/isProduction.js'
import { isPromise } from '../../utils/isPromise.js'
import { unique } from '../../utils/unique.js'
import { get } from '../../utils/get.js'
import { fromPathKey } from '../../utils/pathKey.js'
import { isLazyFile, isLazyBlob } from '../../wire-protocol/values/LazyFile.js'
import { getGlobalObject } from '../../utils/getGlobalObject.js'
import { ShieldValidationError } from '../../shared/ShieldValidationError.js'
import { getRawContext, restoreContext, type Context } from './context/context.js'
import pc from '@brillout/picocolors'
import {
  assertShieldArg,
  isStandardSchema,
  validateArguments,
  type InferInputs,
  type InferOutput,
  type InferOutputs,
  type OptionalUndefined,
  type ShieldArg,
  type StandardSchemaV1,
} from './shield/standardSchema.js'

/** The subset of `config.log.shieldErrors` that gates server-side logging of shield failures. */
type ShieldLogConfig = { dev: boolean; prod: boolean }

/** Context needed to format and gate a shield-error log at a per-call validation site. */
type ShieldValidatorCtx = { telefunctionName: string; telefuncFilePath?: string; shieldErrors: ShieldLogConfig }

/** Structured shield-error detail — `logShieldError` owns the message formatting so every
 *  caller passes only the parts it has context for. */
type ShieldErrorDetail = {
  telefunctionName: string
  telefuncFilePath?: string
  /** Describes what failed — e.g. "the arguments passed to the telefunction" or
   *  "data validated by 'next'". Rendered verbatim. */
  subject: string
  /** The raw verifier output (human-readable breadcrumb). */
  wrongType: string
  /** Optional extra sentence appended before `wrongType` (e.g. JSON of arguments). */
  extra?: string
}

/** Write a shield-error message to the server log, gated by `config.log.shieldErrors`.
 *  Single site owning the "Shield Validation Error:" prefix and message shape. */
function logShieldError(detail: ShieldErrorDetail, shieldErrors: ShieldLogConfig): void {
  if (!((shieldErrors.dev && !isProduction()) || (shieldErrors.prod && isProduction()))) return
  const parts = [
    `Shield Validation Error: ${detail.subject} on telefunction ${formatTelefuncId(detail)} has the wrong type.`,
  ]
  if (detail.extra) parts.push(detail.extra)
  parts.push(`Wrong type: ${detail.wrongType}`)
  console.error(parts.join(' '))
}

/** Turn `{ name: shieldExpr }` entries into a `ShieldValidators` map where each validator
 *  runs `verifyOuter` and auto-logs on failure. Single source for per-call validator building
 *  — used by both the request-side reviver path and the response-side replacer path. */
function buildShieldValidators(entries: Record<string, unknown[]>, ctx: ShieldValidatorCtx): ShieldValidators {
  const validators: ShieldValidators = new Map()
  for (const [name, shield] of Object.entries(entries)) {
    validators.set(name, (...values) => {
      const res = verifyOuter(shield, values)
      if (res !== true) {
        logShieldError(
          {
            telefunctionName: ctx.telefunctionName,
            telefuncFilePath: ctx.telefuncFilePath,
            subject: `data validated by '${name}'`,
            wrongType: res,
          },
          ctx.shieldErrors,
        )
      }
      return res
    })
  }
  return validators
}

/** A shield validator — returns `true` on success, or a formatted error string on failure. */
type ShieldValidator = (...values: unknown[]) => true | string
/** Map of named shield validators for a single value (e.g. a channel's 'data' and 'ack' validators). */
type ShieldValidators = Map<string, ShieldValidator>
/** Request-local binding: per-value shield maps. Built once per request by walking the return value. */
type ValueShields = WeakMap<object, ShieldMap>
/** Raw shield metadata: one verifier tuple per named entry. */
type ShieldMap = Record<string, unknown[]>

const shieldKey = '__telefunc_shield'
const isVerifierKey = '__telefunc_isVerifier'
const isVerifierTupleKey = '__telefunc_isVerifierTuple'
const returnShieldsKey = '__telefunc_returnShields'
const argumentShieldsKey = '__telefunc_argumentShields'
const AsyncGeneratorFunction = async function* () {}.constructor

// An always-successful schema can validate any legacy argument slot.
type BuiltinShield<T> = StandardSchemaV1<T, T> & { [isVerifierKey]: true } & (0 extends 1 & T
    ? { '~standard': { validate: (value: unknown) => StandardSchemaV1.SuccessResult<T> } }
    : [T] extends [null | undefined]
      ? unknown
      : T)
type BuiltinTuple<Legacy extends unknown[], Parsed extends unknown[] = Legacy> = StandardSchemaV1<Parsed, Parsed> & {
  [isVerifierKey]: true
  [isVerifierTupleKey]: true
} & Legacy
// An explicitly typed slot accepts a shield only if the shield's type matches the slot
type LegacyShieldArgs<Args extends unknown[]> = [
  ...{
    [I in keyof Args]: Args[I] extends { [isVerifierKey]: true }
      ? Args[I]
      :
          | (Args[I] & ({ [isVerifierKey]?: never; '~standard'?: never } | null | undefined))
          | BuiltinShield<NoInfer<Args[I]>>
          | BuiltinShield<any>
  },
] & { '~standard'?: never }
// `OptionalFields` lets an object omit a field whose type accepts `undefined`, as the built-in schemas do
type UnwrapBuiltin<T, OptionalFields = false> = 0 extends 1 & T
  ? T
  : T extends BuiltinTuple<infer Legacy, infer Parsed>
    ? OptionalFields extends true
      ? Parsed
      : Legacy
    : T extends StandardSchemaV1<infer Value, unknown> & { [isVerifierKey]: true }
      ? Value
      : T extends readonly unknown[]
        ? { [K in keyof T]: UnwrapBuiltin<T[K], OptionalFields> }
        : T extends Record<string, unknown>
          ? OptionalFields extends true
            ? OptionalUndefined<{ -readonly [K in keyof T]: UnwrapBuiltin<T[K], true> }>
            : { -readonly [K in keyof T]: UnwrapBuiltin<T[K]> }
          : T

type TelefunctionReturn = PromiseLike<unknown> | AsyncGenerator<unknown, any, any>
/** What a shielded telefunction returns: a promise, or the async generator of its `async function*`. */
type ShieldedReturn<Return> = Return extends AsyncGenerator<infer Y, infer R, infer N>
  ? AsyncGenerator<Y, R, N>
  : Promise<Awaited<Return>>
// The telefunction's own type when the returned telefunction has the same signature, which keeps its overloads and generics
type ShieldedTelefunction<Telefunction extends (...args: any[]) => unknown> = [
  keyof Telefunction,
  ReturnType<Telefunction>,
  ShieldedReturn<ReturnType<Telefunction>>,
] extends [never, TelefunctionReturn, ReturnType<Telefunction>]
  ? Telefunction
  : (
      this: ThisParameterType<Telefunction>,
      ...args: Parameters<Telefunction>
    ) => ShieldedReturn<ReturnType<Telefunction>>

/**
 * Validate the arguments of a telefunction with Standard Schemas (Zod, Valibot, ArkType, ...), or with `shield.type`.
 *
 * The telefunction it returns validates the calls from a client and from the server. With Standard Schemas, the
 * telefunction receives what the schemas parsed.
 *
 * https://telefunc.com/shield
 */
function shield<
  const ShieldArgs extends readonly [ShieldArg, ...ShieldArg[]],
  Return extends TelefunctionReturn,
  This = unknown,
>(
  ...args: [
    ...shieldArgs: ShieldArgs,
    // A lone `shield.type.tuple()` is the list of arguments, as with the array below
    handler: ShieldArgs extends readonly [{ [isVerifierTupleKey]: true }]
      ? never
      : (this: This, ...args: InferOutputs<ShieldArgs>) => Return,
  ]
): (this: This, ...args: InferInputs<ShieldArgs>) => ShieldedReturn<Return>
/** @deprecated Pass the types first, and export the telefunction that `shield()` returns: `export const onNewTodo = shield([shield.type.string], async (text) => {})` */
// `A` keeps the three type arguments that callers pass explicitly.
function shield<
  A extends unknown[],
  const TelefunctionArguments extends [...A],
  Telefunction extends (...args: UnwrapBuiltin<TelefunctionArguments>) => unknown,
>(
  telefunction: Telefunction,
  telefunctionShield: LegacyShieldArgs<TelefunctionArguments> | BuiltinTuple<TelefunctionArguments, unknown[]>,
): Telefunction
function shield<
  A extends unknown[],
  const TelefunctionArguments extends [...A],
  Telefunction extends (...args: UnwrapBuiltin<TelefunctionArguments>) => unknown,
>(
  telefunctionShield: LegacyShieldArgs<TelefunctionArguments> | BuiltinTuple<TelefunctionArguments, unknown[]>,
  telefunction: Telefunction,
): ShieldedTelefunction<Telefunction>
function shield(...args: unknown[]): Function {
  const [arg1, arg2] = args
  if (args.length === 2 && isTelefunction(arg1)) return shieldTelefunctionFirst(arg1, arg2)
  if (args.length === 2 && (Array.isArray(arg1) || isVerifierTuple(arg1)) && isTelefunction(arg2)) {
    return shieldWithTypes(arg2, arg1)
  }
  return shieldWithSchemas(args)
}

namespace shield {
  /** The validated TypeScript type of a schema, a `shield.type.*` validator, or a `{ field: schema }` map. */
  export type infer<T extends ShieldArg> = InferOutput<T>
}

/** The deprecated `shield(telefunction, [...])`: it installs the shield on the telefunction and returns it. */
function shieldTelefunctionFirst(telefunction: Telefunction, telefunctionShield: unknown): Function {
  assertUsage(
    !isStandardSchema(telefunctionShield) || isVerifier(telefunctionShield),
    `[shield(telefunction, schema)] Pass the schemas before the telefunction, for example ${pc.code('shield(z.string(), async (name) => {})')}. See https://telefunc.com/shield`,
  )
  assertUsage(
    Array.isArray(telefunctionShield) || isVerifierTuple(telefunctionShield),
    `[shield(telefunction, args)] ${pc.code('args')} should be an array. Example of correct usage: ${pc.code('shield(telefunction, [shield.type.string])')}. Example of wrong usage: ${pc.code('shield(telefunction, shield.type.string)')}.`,
  )
  assertNotShielded(telefunction)
  // Deprecated because it returns the telefunction itself, so the server's own calls of it skip validation
  assertWarning(
    false,
    `[shield(telefunction, [...])] Deprecated: pass the types first, and export the telefunction that shield() returns, for example ${pc.code('export const onNewTodo = shield([shield.type.string], async (text) => {})')}. See https://telefunc.com/migration/shield`,
    { onlyOnce: true },
  )
  installShield(
    telefunction,
    Array.isArray(telefunctionShield) ? shieldType.tuple(...telefunctionShield) : telefunctionShield,
  )
  return telefunction
}

function isTelefunction(thing: unknown): thing is Telefunction {
  return isCallable(thing) && !isVerifier(thing) && !isStandardSchema(thing)
}

function installShield(telefunction: Telefunction, telefunctionShield: TelefunctionShield) {
  ;(telefunction as any)[shieldKey] = telefunctionShield
}

function assertNotShielded(handler: Function) {
  assertUsage(
    !shieldWrappers.has(handler),
    '[shield()] The telefunction already has a shield(): pass all its schemas to one shield(). See https://telefunc.com/shield',
  )
}

function shieldWithTypes(handler: Telefunction, telefunctionShield: TelefunctionShield): Function {
  assertNotShielded(handler)
  assertUsage(
    !Array.isArray(telefunctionShield) ||
      !telefunctionShield.some((item) => isStandardSchema(item) && !isVerifier(item)),
    `[shield([...], telefunction)] Pass Standard Schemas without the array, for example ${pc.code('shield(z.string(), async (name) => {})')}. See https://telefunc.com/shield`,
  )
  // Built once, as `verifyOuter()` would build the tuple of an array on each call
  const verifier = Array.isArray(telefunctionShield) ? shieldType.tuple(...telefunctionShield) : telefunctionShield
  // A telefunction exported as it is, with `shield([...], telefunction)` as a statement of its own, keeps its shield
  installShield(handler, verifier)
  return wrapShieldedHandler(handler, (args) => {
    const verified = verifyOuter(verifier, args)
    return verified === true ? args : verified
  })
}

function shieldWithSchemas(args: unknown[]): Function {
  const handler = args.pop()
  assertUsage(
    isCallable(handler) && !isStandardSchema(handler),
    `[shield()] The last argument should be the telefunction, for example ${pc.code('shield(z.string(), async (name) => {})')}. See https://telefunc.com/shield`,
  )
  assertUsage(
    args.length > 0,
    '[shield()] Pass at least one schema before the telefunction; a telefunction without arguments needs no shield(). See https://telefunc.com/shield',
  )
  assertNotShielded(handler)
  for (let i = 0; i < args.length; i++) assertShieldArg(args[i], `argument ${i}`)
  const shieldArgs = args as ShieldArg[]
  return wrapShieldedHandler(handler, (telefunctionArgs) => validateArguments(shieldArgs, telefunctionArgs))
}

function wrapShieldedHandler(handler: Function, parse: ShieldWrapper['parse']): Function {
  const validate = (args: unknown[]) => {
    const parsed = parse(args)
    return isPromise(parsed) ? unwrapParsedAsync(parsed) : unwrapParsed(parsed)
  }
  const telefunction = callValidated(handler, validate)
  shieldWrappers.set(telefunction, { handler, parse })
  return telefunction
}
function unwrapParsed(parsed: unknown[] | string): unknown[] {
  if (typeof parsed === 'string') throw new ShieldValidationError(parsed)
  return parsed
}
async function unwrapParsedAsync(parsed: Promise<unknown[] | string>): Promise<unknown[]> {
  return unwrapParsed(await parsed)
}

/** Validates a call from the server. `runTelefunc()` validates a call from a client with `parse()`, then calls the handler itself. */
function callValidated(handler: Function, validate: (args: unknown[]) => unknown[] | Promise<unknown[]>): Function {
  if (handler instanceof AsyncGeneratorFunction) {
    return async function* (this: unknown, ...telefunctionArgs: unknown[]) {
      const context = getRawContext()
      const generator: AsyncGenerator<unknown> = handler.apply(this, await validate(telefunctionArgs))
      return yield* withContextOnFirstPull(generator, context)
    }
  }
  return function (this: unknown, ...telefunctionArgs: unknown[]) {
    try {
      const parsedArgs = validate(telefunctionArgs)
      if (isPromise(parsedArgs)) return callAfterValidation(handler, this, parsedArgs, getRawContext())
      const result = handler.apply(this, parsedArgs)
      // A function that returns an async generator keeps returning it when validation passes synchronously
      return isAsyncGenerator(result) ? result : Promise.resolve(result)
    } catch (err) {
      return Promise.reject(err)
    }
  }
}
// The first pull runs the handler up to its first `yield`, in the context of that pull's caller
function withContextOnFirstPull(
  generator: AsyncGenerator<unknown>,
  context: Context | null,
): AsyncIterableIterator<unknown> {
  let isFirstPull = true
  return {
    [Symbol.asyncIterator]() {
      return this
    },
    next(sent?: unknown) {
      if (!isFirstPull) return generator.next(sent)
      isFirstPull = false
      return restoreContext(context, () => generator.next(sent))
    },
    throw: (err?: unknown) => generator.throw(err),
    return: (value?: unknown) => generator.return(value),
  }
}
async function callAfterValidation(
  handler: Function,
  thisArg: unknown,
  parsedArgs: Promise<unknown[]>,
  context: Context | null,
) {
  const args = await parsedArgs
  // We restore the caller's context because the handler starts after validation, outside of the caller's synchronous call
  return restoreContext(context, () => handler.apply(thisArg, args))
}

type ShieldWrapper = {
  handler: Function
  /** The parsed arguments, or why they are invalid */
  parse: (args: unknown[]) => unknown[] | string | Promise<unknown[] | string>
}
const { shieldWrappers } = getGlobalObject('shield.ts', {
  shieldWrappers: new WeakMap<Function, ShieldWrapper>(),
})

function getShieldWrapper(telefunction: Telefunction): ShieldWrapper | undefined {
  return shieldWrappers.get(telefunction)
}

/** Called by generated code at module load: installs the shield generated from the telefunction's TypeScript types. */
function __applyShield(telefunction: Telefunction, telefunctionShield: unknown[]) {
  // The user's shield() validates the arguments
  if (shieldWrappers.has(telefunction) || getTelefunctionShield(telefunction)) return
  installShield(telefunction, telefunctionShield)
}

type Telefunction = Function

function shieldIsMissing(telefunction: Telefunction): boolean {
  const telefunctionShield = getTelefunctionShield(telefunction)
  return telefunctionShield === null
}

function shieldApply(telefunction: Telefunction, args: unknown[]): true | string {
  const telefunctionShield = getTelefunctionShield(telefunction)
  assert(telefunctionShield !== null)
  return verifyOuter(telefunctionShield, args)
}

type TelefunctionShield = unknown[] | Verifier
function getTelefunctionShield(telefunction: Telefunction): TelefunctionShield | null {
  return (telefunction as any)[shieldKey] || null
}

function shieldToHumandReadable(telefunctionShield: TelefunctionShield): string {
  return StringBetter(telefunctionShield)
}
// Like `String()` but with support for objects and arrays
function StringBetter(thing: unknown): string {
  if (isPlainObject(thing)) {
    let str = ''
    const entries = Object.entries(thing)
    entries.forEach(([key, val], i) => {
      str += `${String(key)}:${StringBetter(val)}`
      const isLast = i === entries.length - 1
      if (!isLast) {
        str += ','
      }
    })
    str = `{${str}}`
    return str
  }
  if (Array.isArray(thing)) {
    return `[${thing.map((el) => StringBetter(el)).join(',')}]`
  }
  return String(thing)
}

function verifyOuter(verifier: unknown, args: unknown): true | string {
  assert(Array.isArray(args))
  if (Array.isArray(verifier)) {
    verifier = shieldType.tuple(...verifier)
    assert(isVerifierTuple(verifier))
  }
  if (isVerifierTuple(verifier)) {
    return verifyRecursive(verifier, args, '[root]')
  }
  assert(false)
}
function verifyRecursive(verifier: unknown, arg: unknown, breadcrumbs: string): true | string {
  assert(breadcrumbs.startsWith('[root]'))

  if (isVerifier(verifier)) {
    return verifier(arg, breadcrumbs)
  }

  if (isPlainObject(verifier)) {
    const obj = verifier
    return verifyObject(obj, arg, breadcrumbs)
  }

  if (verifier === undefined) {
    return (shieldType.const(undefined) as any as Verifier)(arg, breadcrumbs)
  }

  const errorPrefix = `[shield()] Bad shield definition: ${breadcrumbs}`
  const errorSuffix = `See https://telefunc.com/shield`
  assertUsage(
    !Array.isArray(verifier),
    errorPrefix +
      ' is a plain JavaScript array which is forbidden: use `shield.type.tuple()` instead of `[]`. ' +
      errorSuffix,
  )
  assertUsage(
    false,
    `${errorPrefix} is \`${getTypeName(
      verifier,
    )}\` which is forbidden. Always use \`shield.type[x]\` or a plain JavaScript Object. ${errorSuffix}`,
  )
}

function verifyObject(obj: Record<string, unknown>, arg: unknown, breadcrumbs: string): true | string {
  if (!isPlainObject(arg)) {
    return errorMessage(breadcrumbs, getTypeName(arg), 'object')
  }
  for (const key of unique([...Object.keys(obj), ...Object.keys(arg)])) {
    const res = verifyRecursive(
      Object.hasOwn(obj, key) ? obj[key] : undefined,
      Object.hasOwn(arg, key) ? arg[key] : undefined,
      `${breadcrumbs} > [object: value of key \`${key}\`]`,
    )
    if (res !== true) {
      return res
    }
  }
  return true
}

const shieldType = (() => {
  const or = <T extends unknown[]>(...elements: T): BuiltinShield<UnwrapBuiltin<T[number], true>> => {
    const verifier = (input: unknown, breadcrumbs: string) => {
      const typeTargets = elements.map((el) => verifyRecursive(el, input, `${breadcrumbs}`))
      if (typeTargets.includes(true)) {
        return true
      }
      return `${breadcrumbs} is of wrong type`
    }
    markVerifier(verifier)
    verifier.toString = () => elements.map((el) => StringBetter(el)).join('|')
    return verifier as any
  }
  const tuple = <T extends unknown[]>(...elements: T): BuiltinTuple<UnwrapBuiltin<T>, UnwrapBuiltin<T, true>> => {
    const verifier = (input: unknown, breadcrumbs: string) => {
      if (!Array.isArray(input)) {
        return errorMessage(breadcrumbs, getTypeName(input), 'tuple')
      }
      const errorMessages = [...Array(Math.max(input.length, elements.length)).keys()]
        .map((i) =>
          verifyRecursive(
            i > elements.length - 1 ? shieldType.const(undefined) : elements[i],
            input[i],
            `${breadcrumbs} > [tuple: element ${i}]`,
          ),
        )
        .filter((res) => res !== true)
      if (errorMessages.length === 0) {
        return true
      }
      return errorMessages[0]!
    }
    markVerifier(verifier)
    markVerifierTuple(verifier)
    verifier.toString = () => StringBetter(elements)
    return verifier as any
  }
  const array = <T>(arrayType: T): BuiltinShield<UnwrapBuiltin<T, true>[]> => {
    const verifier = (input: unknown, breadcrumbs: string) => {
      if (!Array.isArray(input)) {
        return errorMessage(breadcrumbs, getTypeName(input), 'array')
      }
      const errorMessages = input
        .map((_, i) => verifyRecursive(arrayType, input[i], `${breadcrumbs} > [array element ${i}]`))
        .filter((res) => res !== true)
      if (errorMessages.length === 0) {
        return true
      }
      return errorMessages[0]!
    }
    markVerifier(verifier)
    verifier.toString = () => {
      let s = StringBetter(arrayType)
      if (s.includes(',')) {
        s = `(${s})`
      }
      s = `${s}[]`
      return s
    }
    return verifier as any
  }
  const object = <T>(objectType: T): BuiltinShield<Record<string, UnwrapBuiltin<T, true>>> => {
    const verifier = (input: unknown, breadcrumbs: string) => {
      if (typeof input !== 'object' || input === null || input.constructor !== Object) {
        return errorMessage(breadcrumbs, getTypeName(input), 'object')
      }
      const errorMessages = Object.entries(input)
        .map(([key, val]) => verifyRecursive(objectType, val, `${breadcrumbs} > [object: value of key \`${key}\`]`))
        .filter((res) => res !== true)
      if (errorMessages.length === 0) {
        return true
      }
      return errorMessages[0]!
    }
    markVerifier(verifier)
    verifier.toString = () => {
      let s = StringBetter(objectType)
      if (s.includes(',')) {
        s = `(${s})`
      }
      s = `Record<string, ${s}}`
      return s
    }
    return verifier as any
  }

  const const_ = <T extends Readonly<number> | Readonly<string> | Readonly<boolean> | undefined | null>(
    val: T,
  ): BuiltinShield<T> => {
    const verifier = (input: unknown, breadcrumbs: string) =>
      input === val ? true : errorMessage(breadcrumbs, String(input), String(val))
    markVerifier(verifier)
    verifier.toString = () => StringBetter(val)
    return verifier as any
  }

  const string = ((): BuiltinShield<string> => {
    const verifier = (input: unknown, breadcrumbs: string) =>
      typeof input === 'string' ? true : errorMessage(breadcrumbs, getTypeName(input), 'string')
    markVerifier(verifier)
    verifier.toString = () => 'string'
    return verifier as any
  })()
  const number = ((): BuiltinShield<number> => {
    const verifier = (input: unknown, breadcrumbs: string) =>
      typeof input === 'number' ? true : errorMessage(breadcrumbs, getTypeName(input), 'number')
    markVerifier(verifier)
    verifier.toString = () => 'number'
    return verifier as any
  })()
  const boolean = ((): BuiltinShield<boolean> => {
    const verifier = (input: unknown, breadcrumbs: string) =>
      input === true || input === false ? true : errorMessage(breadcrumbs, getTypeName(input), 'boolean')
    markVerifier(verifier)
    verifier.toString = () => 'boolean'
    return verifier as any
  })()
  const date = ((): BuiltinShield<Date> => {
    const verifier = (input: unknown, breadcrumbs: string) =>
      typeof input === 'object' && input !== null && input.constructor === Date
        ? true
        : errorMessage(breadcrumbs, getTypeName(input), 'date')
    markVerifier(verifier)
    verifier.toString = () => 'date'
    return verifier as any
  })()
  const file = ((): BuiltinShield<File> => {
    const verifier = (input: unknown, breadcrumbs: string) =>
      input instanceof File || isLazyFile(input) ? true : errorMessage(breadcrumbs, getTypeName(input), 'file')
    markVerifier(verifier)
    verifier.toString = () => 'file'
    return verifier as any
  })()
  const blob = ((): BuiltinShield<Blob> => {
    const verifier = (input: unknown, breadcrumbs: string) =>
      input instanceof Blob || isLazyBlob(input) ? true : errorMessage(breadcrumbs, getTypeName(input), 'blob')
    markVerifier(verifier)
    verifier.toString = () => 'blob'
    return verifier as any
  })()
  const readableStream = ((): BuiltinShield<ReadableStream> => {
    const verifier = (input: unknown, breadcrumbs: string) =>
      input instanceof ReadableStream ? true : errorMessage(breadcrumbs, getTypeName(input), 'readableStream')
    markVerifier(verifier)
    verifier.toString = () => 'readableStream'
    return verifier as any
  })()
  const function_ = ((): BuiltinShield<Function> => {
    const verifier = (input: unknown, breadcrumbs: string) =>
      isCallable(input) ? true : errorMessage(breadcrumbs, getTypeName(input), 'function')
    markVerifier(verifier)
    verifier.toString = () => 'function'
    return verifier as any
  })()
  const any = ((): BuiltinShield<any> => {
    const verifier = () => true as const
    markVerifier(verifier)
    verifier.toString = () => 'any'
    return verifier as any
  })()
  // Matches TypeScript's `never`: no runtime value is permitted. Emitted by the generator
  // for positions whose type resolves to `never` (e.g. `ChannelData<never>` when a direction
  // is disabled). A malicious non-TS client bypassing the typed API gets rejected here.
  const never_ = ((): BuiltinShield<never> => {
    const verifier = (input: unknown, breadcrumbs: string) => errorMessage(breadcrumbs, getTypeName(input), 'never')
    markVerifier(verifier)
    verifier.toString = () => 'never'
    return verifier as any
  })()

  return {
    string,
    number,
    boolean,
    date,
    file,
    blob,
    readableStream,
    function: function_,
    array,
    object,
    or,
    tuple,
    const: const_,
    optional: <T>(param: T) => or(param, const_(undefined)),
    nullable: <T>(param: T) => or(param, const_(null)),
    any,
    never: never_,
  }
})()
shield.type = shieldType

function registerShieldType(name: string, verify: (input: unknown) => boolean) {
  const verifier = (input: unknown, breadcrumbs: string) =>
    verify(input) ? true : errorMessage(breadcrumbs, getTypeName(input), name)
  markVerifier(verifier)
  verifier.toString = () => name
  const typeBag: Record<string, unknown> = shieldType
  typeBag[name] = verifier
}

function errorMessage(breadcrumbs: string, is: string, should: string) {
  return `${breadcrumbs} is \`${is}\` but should be \`${should}\`.`
}

type Verifier = ((input: unknown, breadcrumbs: string) => true | string) & {
  [isVerifierKey]?: true
  [isVerifierTupleKey]?: true
  '~standard'?: StandardSchemaV1.Props
}

function isVerifier(thing: unknown): thing is Verifier {
  return (thing as any) && (thing as any)[isVerifierKey] === true
}
function markVerifier(verifier: Verifier) {
  assert(isCallable(verifier))
  verifier[isVerifierKey] = true
  verifier['~standard'] = {
    version: 1,
    vendor: 'telefunc',
    validate(value) {
      const result = verifier(value, '[root]')
      return result === true ? { value } : { issues: [{ message: result }] }
    },
  }
}

function isVerifierTuple(thing: unknown): thing is Verifier {
  return isVerifier(thing) && thing[isVerifierTupleKey] === true
}
function markVerifierTuple(verifier: Verifier) {
  verifier[isVerifierTupleKey] = true
}

function getTypeName(thing: unknown): string {
  if (thing === null) {
    return 'null'
  }
  if (thing === undefined) {
    return 'undefined'
  }

  if (typeof thing === 'object') {
    assert(thing !== null)
    if (thing.constructor === Date) {
      return 'date'
    }
    if (thing instanceof File || isLazyFile(thing)) {
      return 'file'
    }
    if (thing instanceof Blob || isLazyBlob(thing)) {
      return 'blob'
    }
    if (thing instanceof ReadableStream) {
      return 'readableStream'
    }
    if (Array.isArray(thing)) {
      return 'array'
    }
  }

  return typeof thing
}

// === Return & argument shields ===

/** Called by generated code at module load — stores return shield metadata on the telefunction.
 *  `shields` maps each shielded path in the return value to a named map of verifier tuples. */
function __applyReturnShields(fn: Function, shields: Record<string, ShieldMap>) {
  ;(fn as any)[returnShieldsKey] = shields
}

/** Called by generated code at module load — stores argument shield metadata on the telefunction.
 *  `shields` maps each shielded path in the arguments (rooted at arg index) to a named map of verifier tuples. */
function __applyArgumentShields(fn: Function, shields: Record<string, ShieldMap>) {
  ;(fn as any)[argumentShieldsKey] = shields
}

/** Called at runtime after a telefunction returns — walks the return tree and resolves the telefunction's
 *  shield metadata into per-value bindings. The serializer looks up values in this map during replacement. */
function resolveReturnShields(result: unknown, telefunction: Function): ValueShields {
  const valueShields: ValueShields = new WeakMap()
  const shields: Record<string, ShieldMap> | undefined = (telefunction as any)[returnShieldsKey]
  if (!shields) return valueShields
  for (const [pathKey, shieldMap] of Object.entries(shields)) {
    const target = pathKey === '' ? result : get(result, fromPathKey(pathKey))
    if (isObjectOrFunction(target)) valueShields.set(target, shieldMap)
  }
  return valueShields
}

/** Returns the telefunction's argument shield map (path → ShieldMap), or undefined if none declared.
 *  Consumed by the request-side reviver to build per-path validators at revive time. */
function getArgumentShields(telefunction: Function): Record<string, ShieldMap> | undefined {
  return (telefunction as any)[argumentShieldsKey]
}
