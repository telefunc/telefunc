export { shield }
export { getShieldWrapper }
export { __applyShield }
export { shieldIsMissing }
export { shieldApply }
export { shieldToHumandReadable }
export { registerShieldType }
export { logShieldError }
export { buildShieldValidators }
export { __applyReturnShields, __applyArgumentShields, resolveReturnShields, getArgumentShields }
export type { ShieldValidator, ShieldValidators, ValueShields, ShieldLogConfig, ShieldValidatorCtx }
export type { BuiltinShield }

import { formatTelefuncId } from '../../shared/TelefuncId.js'
import { assert, assertUsage } from '../../utils/assert.js'
import { addAsyncGeneratorMethods } from '../../utils/addAsyncGeneratorMethods.js'
import { isAsyncGenerator } from '../../utils/isAsyncGenerator.js'
import { isCallable } from '../../utils/isCallable.js'
import { isObject } from '../../utils/isObject.js'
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
  mapMaybePromise,
  setField,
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
const returnShieldsKey = '__telefunc_returnShields'
const argumentShieldsKey = '__telefunc_argumentShields'

type BuiltinShield<T> = StandardSchemaV1<T, T> & { [isVerifierKey]: true }
/** What `shield.type`'s combinators take: `shield.type.*` validators, and plain `{ field: validator }` objects of them. */
type BuiltinArg = BuiltinShield<any> | BuiltinRecord
type BuiltinRecord = { readonly [field: string]: BuiltinArg; readonly [field: symbol]: never }
type UnwrapBuiltin<T> = T extends BuiltinShield<infer Value>
  ? Value
  : T extends readonly unknown[]
    ? { [K in keyof T]: UnwrapBuiltin<T[K]> }
    : T extends Record<string, unknown>
      ? OptionalUndefined<{ -readonly [K in keyof T]: UnwrapBuiltin<T[K]> }>
      : never

type TelefunctionReturn = PromiseLike<unknown> | AsyncGenerator<unknown, any, any>
/** What a shielded telefunction returns: a promise, or the async generator of its `async function*`. */
type ShieldedReturn<Return> = Return extends AsyncGenerator<infer Y, infer R, infer N>
  ? AsyncGenerator<Y, R, N>
  : Promise<Awaited<Return>>

/**
 * Validate the arguments of a telefunction with Standard Schemas (Zod, Valibot, ArkType, ...), or with `shield.type`.
 *
 * The telefunction it returns validates the calls from a client and from the server. With Standard Schemas, the
 * telefunction receives what the schemas parsed.
 *
 * https://telefunc.com/shield
 */
function shield<const ShieldArgs extends readonly [ShieldArg, ...ShieldArg[]], Return extends TelefunctionReturn>(
  ...args: [...shieldArgs: ShieldArgs, handler: (this: void, ...args: InferOutputs<ShieldArgs>) => Return]
): (...args: InferInputs<ShieldArgs>) => ShieldedReturn<Return>
function shield(...args: unknown[]): Function {
  const handler = args.pop()
  assertUsage(
    isCallable(handler) && !isStandardSchema(handler),
    `[shield()] The last argument should be the telefunction, for example ${pc.code('shield(z.string(), async (name) => {})')}. See https://telefunc.com/shield`,
  )
  assertUsage(
    args.length > 0,
    '[shield()] Pass at least one schema before the telefunction; a telefunction without arguments needs no shield(). See https://telefunc.com/shield',
  )
  assertUsage(
    !shieldWrappers.has(handler),
    '[shield()] The telefunction already has a shield(): pass all its schemas to one shield(). See https://telefunc.com/shield',
  )
  for (let i = 0; i < args.length; i++) assertShieldArg(args[i], `argument ${i}`)
  const shieldArgs = args as ShieldArg[]
  const parse = (telefunctionArgs: unknown[]) => validateArguments(shieldArgs, telefunctionArgs)
  const telefunction = callValidated(handler, (telefunctionArgs) =>
    mapMaybePromise(parse(telefunctionArgs), unwrapParsed),
  )
  shieldWrappers.set(telefunction, { handler, parse })
  return telefunction
}

namespace shield {
  /** The validated TypeScript type of a schema, a `shield.type.*` validator, or a `{ field: schema }` map. */
  export type infer<T extends ShieldArg> = InferOutput<T>
}

function unwrapParsed(parsed: unknown[] | string): unknown[] {
  if (typeof parsed === 'string') throw new ShieldValidationError(parsed)
  return parsed
}

const AsyncGeneratorFunction = async function* () {}.constructor
/** Validates a call from the server. `runTelefunc()` validates a call from a client with `parse()`, then calls the handler itself. */
function callValidated(handler: Function, validate: (args: unknown[]) => unknown[] | Promise<unknown[]>): Function {
  const isGeneratorFunction = handler instanceof AsyncGeneratorFunction
  return function (...telefunctionArgs: unknown[]) {
    let result: Promise<unknown>
    try {
      const parsedArgs = validate(telefunctionArgs)
      if (isPromise(parsedArgs)) {
        result = callAfterValidation(handler, parsedArgs, getRawContext())
      } else {
        const resultSync = handler.apply(null, parsedArgs)
        // A telefunction that returns an async generator keeps returning it when validation passes synchronously
        return isAsyncGenerator(resultSync) ? resultSync : Promise.resolve(resultSync)
      }
    } catch (err) {
      result = Promise.reject(err)
    }
    // A caller may pull or await the result later: its rejection reaches it then, never as an unhandled one
    result.catch(() => {})
    return isGeneratorFunction ? generatorAfter(result) : withAsyncGeneratorMethods(result)
  }
}
async function callAfterValidation(handler: Function, parsedArgs: Promise<unknown[]>, context: Context | null) {
  const args = await parsedArgs
  // We restore the caller's context because the handler starts after validation, outside of the caller's synchronous call
  const result = restoreContext(context, () => handler.apply(null, args))
  return isAsyncGenerator(result) ? withContextOnFirstPull(result, context) : result
}
// An `async function*` returns an async generator, also when it is called before validation ends
function generatorAfter(generator: Promise<unknown>): AsyncGenerator<unknown> {
  return (async function* () {
    return yield* (await generator) as AsyncIterable<unknown>
  })()
}
// Until validation ends, the result is a promise: it gets the methods of the async generator it may resolve to
function withAsyncGeneratorMethods(result: Promise<unknown>): Promise<unknown> {
  let generator: Promise<AsyncGenerator<unknown>> | undefined
  addAsyncGeneratorMethods(result, () => {
    generator ??= result.then((value) => {
      assertUsage(isAsyncGenerator(value), '`for await...of` can only be used for an async generator telefunction')
      return value
    })
    return generator
  })
  return result
}
// Deno's synchronous context store (denoland/deno#37184) is empty after `await validate()`, so the first pull restores the caller's context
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
  if (shieldWrappers.has(telefunction)) return
  ;(telefunction as any)[shieldKey] = telefunctionShield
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

type TelefunctionShield = unknown[]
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

function verifyOuter(verifier: unknown[], args: unknown[]): true | string {
  return verifyRecursive(tupleVerifier(verifier), args, '[root]')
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
    const keyBreadcrumbs = `${breadcrumbs} > [object: value of key \`${key}\`]`
    const isDeclared = Object.hasOwn(obj, key)
    // A key that the verifier doesn't declare is refused, also if its value is `undefined`
    if (!isDeclared && arg[key] === undefined) return `${keyBreadcrumbs} is \`undefined\` but should be missing.`
    const res = verifyRecursive(
      isDeclared ? obj[key] : undefined,
      Object.hasOwn(arg, key) ? arg[key] : undefined,
      keyBreadcrumbs,
    )
    if (res !== true) {
      return res
    }
  }
  return true
}

/** Why the input is invalid, `true` to pass the input itself, or the value to pass and whether it lacks an input field */
type Parsed = string | true | { value: unknown; exact: boolean }
function parseRecursive(verifier: unknown, arg: unknown, breadcrumbs: string): Parsed {
  if (isVerifier(verifier)) return verifier.parse ? verifier.parse(arg, breadcrumbs) : verifier(arg, breadcrumbs)
  if (!isPlainObject(verifier)) return verifyRecursive(verifier, arg, breadcrumbs)
  if (!isPlainObject(arg)) return errorMessage(breadcrumbs, getTypeName(arg), 'object')
  const output: Record<string, unknown> = {}
  let exact = true
  for (const key of Object.keys(verifier)) {
    const isPresent = Object.hasOwn(arg, key)
    const value = isPresent ? arg[key] : undefined
    const parsed = parseRecursive(verifier[key], value, `${breadcrumbs} > [object: value of key \`${key}\`]`)
    if (typeof parsed === 'string') return parsed
    if (parsed !== true) exact &&= parsed.exact
    setField(output, key, isPresent, parsed === true ? value : parsed.value)
  }
  exact &&= Object.keys(arg).every((key) => Object.hasOwn(verifier, key))
  return { value: output, exact }
}
/** `items` parsed by `parseItem()`; a copy only if an item changes */
function parseItems(items: unknown[], length: number, parseItem: (item: unknown, i: number) => Parsed): Parsed {
  let copy: unknown[] | null = null
  let exact = true
  for (let i = 0; i < length; i++) {
    const parsed = parseItem(items[i], i)
    if (typeof parsed === 'string') return parsed
    if (parsed === true) continue
    exact &&= parsed.exact
    if (parsed.value !== items[i]) (copy ??= items.slice())[i] = parsed.value
  }
  return copy === null && exact ? true : { value: copy ?? items, exact }
}

function tupleVerifier(elements: unknown[]): Verifier {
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
  ;(verifier as Verifier).parse = (input, breadcrumbs) => {
    if (!Array.isArray(input)) return verifier(input, breadcrumbs)
    return parseItems(input, Math.max(input.length, elements.length), (item, i) =>
      parseRecursive(elements[i], item, `${breadcrumbs} > [tuple: element ${i}]`),
    )
  }
  verifier.toString = () => StringBetter(elements)
  return verifier
}

const shieldType = (() => {
  const or = <T extends BuiltinArg[]>(...elements: T): BuiltinShield<UnwrapBuiltin<T[number]>> => {
    elements.forEach((el, i) => assertBuiltinArg(el, 'or', `argument ${i}`))
    const verifier = (input: unknown, breadcrumbs: string) => {
      const typeTargets = elements.map((el) => verifyRecursive(el, input, `${breadcrumbs}`))
      if (typeTargets.includes(true)) {
        return true
      }
      return `${breadcrumbs} is of wrong type`
    }
    markVerifier(verifier)
    // The first branch that keeps every field of the input, else the first that accepts it
    ;(verifier as Verifier).parse = (input, breadcrumbs) => {
      let lossy: Parsed | undefined
      for (const el of elements) {
        const parsed = parseRecursive(el, input, breadcrumbs)
        if (typeof parsed === 'string') continue
        if (parsed === true || parsed.exact) return parsed
        lossy ??= parsed
      }
      return lossy ?? `${breadcrumbs} is of wrong type`
    }
    verifier.toString = () => elements.map((el) => StringBetter(el)).join('|')
    return verifier as any
  }
  const tuple = <T extends BuiltinArg[]>(...elements: T): BuiltinShield<UnwrapBuiltin<T>> => {
    elements.forEach((el, i) => assertBuiltinArg(el, 'tuple', `argument ${i}`))
    return tupleVerifier(elements) as any
  }
  const array = <T extends BuiltinArg>(arrayType: T): BuiltinShield<UnwrapBuiltin<T>[]> => {
    assertBuiltinArg(arrayType, 'array', 'argument')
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
    ;(verifier as Verifier).parse = (input, breadcrumbs) => {
      if (!Array.isArray(input)) return verifier(input, breadcrumbs)
      // A hole of a sparse array is skipped, as `verifier()` skips it
      return parseItems(input, input.length, (item, i) =>
        i in input ? parseRecursive(arrayType, item, `${breadcrumbs} > [array element ${i}]`) : true,
      )
    }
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
  const object = <T extends BuiltinArg>(objectType: T): BuiltinShield<Record<string, UnwrapBuiltin<T>>> => {
    assertBuiltinArg(objectType, 'object', 'argument')
    const verifier = (input: unknown, breadcrumbs: string) => {
      if (!isPlainObject(input)) {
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
    ;(verifier as Verifier).parse = (input, breadcrumbs) => {
      if (!isPlainObject(input)) return verifier(input, breadcrumbs)
      const output: Record<string, unknown> = {}
      let exact = true
      for (const [key, value] of Object.entries(input)) {
        const parsed = parseRecursive(objectType, value, `${breadcrumbs} > [object: value of key \`${key}\`]`)
        if (typeof parsed === 'string') return parsed
        if (parsed !== true) exact &&= parsed.exact
        setField(output, key, true, parsed === true ? value : parsed.value)
      }
      return { value: output, exact }
    }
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
      input === val
        ? true
        : errorMessage(breadcrumbs, isObject(input) ? getTypeName(input) : String(input), String(val))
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
    optional: <T extends BuiltinArg>(param: T) => {
      assertBuiltinArg(param, 'optional', 'argument')
      return or(param, const_(undefined))
    },
    nullable: <T extends BuiltinArg>(param: T) => {
      assertBuiltinArg(param, 'nullable', 'argument')
      return or(param, const_(null))
    },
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

// What `verifyRecursive()` accepts; a schema of another library can be used in a `{ field: schema }` object passed to shield()
function assertBuiltinArg(arg: unknown, combinator: string, path: string): void {
  if (isVerifier(arg) || arg === undefined) return
  assertUsage(
    isPlainObject(arg),
    `[shield.type.${combinator}()] The ${path} should be a ${pc.code('shield.type.*')} validator or a plain ${pc.code('{ field: validator }')} object of them. See https://telefunc.com/shield`,
  )
  assertUsage(
    Object.getOwnPropertySymbols(arg).length === 0,
    `[shield.type.${combinator}()] The ${path} has a symbol key: a ${pc.code('{ field: validator }')} object can only have string keys. See https://telefunc.com/shield`,
  )
  for (const field of Object.keys(arg)) assertBuiltinArg(arg[field], combinator, `${path}.${field}`)
}

function errorMessage(breadcrumbs: string, is: string, should: string) {
  return `${breadcrumbs} is \`${is}\` but should be \`${should}\`.`
}

type Verifier = ((input: unknown, breadcrumbs: string) => true | string) & {
  [isVerifierKey]?: true
  /** Unlike the verifier, drops the fields of objects that the verifier doesn't declare */
  parse?: (input: unknown, breadcrumbs: string) => Parsed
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
      const parsed = parseRecursive(verifier, value, '[root]')
      if (typeof parsed === 'string') return { issues: [{ message: parsed }] }
      return { value: parsed === true ? value : parsed.value }
    },
  }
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
