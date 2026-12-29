export { shield }
export { shieldWrappers }
export { __applyShield }
export { shieldIsMissing }
export { shieldApply }
export { shieldToHumandReadable }
export { registerShieldType }
export { logShieldError }
export { buildShieldValidators }
export { logInvalidData }
export { __applyReturnShields, __applyArgumentShields, resolveReturnShields, resolveArgumentShields }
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
import { getOrCreate } from '../../utils/getOrCreate.js'
import { isOfTemplate } from '../../utils/isOfTemplate.js'
import { isLazyFile, isLazyBlob } from '../../wire-protocol/values/LazyFile.js'
import { getGlobalObject } from '../../utils/getGlobalObject.js'
import { ShieldValidationError } from '../../shared/ShieldValidationError.js'
import { getRawContext, restoreContext, type Context } from './context/context.js'
import pc from '@brillout/picocolors'
import { addKept, isKept, isListing, verifyChange } from './shield/keptFields.js'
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

/** Log that the data validated by the shield called `name` has the wrong type. */
function logInvalidData(name: string, wrongType: string, ctx: ShieldValidatorCtx): void {
  const { telefunctionName, telefuncFilePath, shieldErrors } = ctx
  logShieldError(
    { telefunctionName, telefuncFilePath, subject: `data validated by '${name}'`, wrongType },
    shieldErrors,
  )
}

/** Turn the `{ name: shieldExpr }` entries of a value's places into a `ShieldValidators` map where each validator
 *  runs `verifyOuter` and auto-logs on failure. Single source for per-call validator building
 *  — used by both the request-side reviver path and the response-side replacer path. */
function buildShieldValidators(places: Iterable<Place>, ctx: ShieldValidatorCtx): ShieldValidators {
  const shieldsByName = new Map<string, TelefunctionShield[]>()
  for (const { shields = {} } of places) {
    for (const [name, shield] of Object.entries(shields)) getOrCreate(shieldsByName, name, () => []).push(shield)
  }
  const validators: ShieldValidators = new Map()
  for (const [name, shields] of shieldsByName) {
    const logged = (res: true | string) => {
      if (res !== true) logInvalidData(name, res, ctx)
      return res
    }
    const verify = (...values: unknown[]) => verifyAny(shields, values)
    const validate = (...values: unknown[]) => logged(verify(...values))
    const change = (value: unknown, previous: unknown) => logged(verifyChange(value, previous, verify))
    validators.set(name, Object.assign(validate, { change }))
  }
  return validators
}

/** A function at several places accepts what one of its types accepts. */
function verifyAny(shields: TelefunctionShield[], values: unknown[]): true | string {
  let res: true | string = true
  for (const shield of shields) {
    res = verifyOuter(shield, values)
    if (res === true) break
  }
  return res
}

/** A shield validator — returns `true` on success, or a formatted error string on failure. */
type ShieldValidator = {
  (...values: unknown[]): true | string
  /** Also accepts a field that the type doesn't declare, if `previous` has it with the same value, where an object of that
   *  type may be. */
  change(value: unknown, previous: unknown): true | string
}
/** Map of named shield validators for a single value (e.g. a channel's 'data' and 'ack' validators). */
type ShieldValidators = Map<string, ShieldValidator>
/** Request-local binding: the places at which a value has each of its objects and functions. */
type ValueShields = WeakMap<object, Set<Place>>
/** Raw shield metadata, per named entry. */
type ShieldMap = Record<string, TelefunctionShield>

const shieldKey = '__telefunc_shield'
const isVerifierKey = '__telefunc_isVerifier'
const returnShieldsKey = '__telefunc_returnShields'
const argumentShieldsKey = '__telefunc_argumentShields'

type BuiltinShield<T> = StandardSchemaV1<T, T> & { [isVerifierKey]: true }
/** What `shield.type`'s combinators take: `shield.type.*` validators, and plain `{ field: validator }` objects of them. */
type BuiltinArg = BuiltinShield<unknown> | BuiltinRecord
type BuiltinRecord = { readonly [field: string]: BuiltinArg; readonly [field: symbol]: never }
type UnwrapBuiltin<T> = T extends BuiltinShield<infer Value>
  ? Value
  : T extends readonly unknown[]
    ? { [K in keyof T]: UnwrapBuiltin<T[K]> }
    : T extends Record<string, unknown>
      ? OptionalUndefined<{ -readonly [K in keyof T]: UnwrapBuiltin<T[K]> }>
      : never

type TelefunctionReturn = PromiseLike<unknown> | AsyncGenerator<unknown, unknown, never>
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

/** Validates a call from the server. `runTelefunc()` validates a call from a client with `parse()`, then calls the handler itself. */
function callValidated(handler: Function, validate: (args: unknown[]) => unknown[] | Promise<unknown[]>): Function {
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
    // Until validation ends, the result is a promise: it gets the methods of the async generator it may resolve to
    addAsyncGeneratorMethods(result)
    return result
  }
}
async function callAfterValidation(handler: Function, parsedArgs: Promise<unknown[]>, context: Context | null) {
  const args = await parsedArgs
  // We restore the caller's context because the handler starts after validation, outside of the caller's synchronous call
  const result = restoreContext(context, () => handler.apply(null, args))
  return isAsyncGenerator(result) ? readInCallerContext(result, context) : result
}
// The generator's body runs on its pulls, which come after validation: each of them runs in the caller's context
function readInCallerContext(generator: AsyncGenerator<unknown>, context: Context | null): AsyncGenerator<unknown> {
  const inContext = <T>(fn: () => T): T => restoreContext(context, fn)
  return {
    [Symbol.asyncIterator]() {
      return this
    },
    next: (sent?: unknown) => inContext(() => generator.next(sent)),
    throw: (err?: unknown) => inContext(() => generator.throw(err)),
    return: (value?: unknown) => inContext(() => generator.return(value)),
    async [Symbol.asyncDispose]() {
      await this.return(undefined)
    },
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

/** Called by generated code at module load: installs the shield generated from the telefunction's TypeScript types. */
function __applyShield(telefunction: Telefunction, telefunctionShield: TelefunctionShield) {
  // The user's shield() validates the arguments
  if (shieldWrappers.has(telefunction)) return
  ;(telefunction as ShieldedFunction)[shieldKey] = telefunctionShield
}

type Telefunction = Function
type ShieldedFunction = Telefunction & {
  [shieldKey]?: TelefunctionShield
  [returnShieldsKey]?: Place
  [argumentShieldsKey]?: Place
}

function shieldIsMissing(telefunction: Telefunction): boolean {
  const telefunctionShield = getTelefunctionShield(telefunction)
  return telefunctionShield === null
}

function shieldApply(telefunction: Telefunction, args: unknown[]): true | string {
  const telefunctionShield = getTelefunctionShield(telefunction)
  assert(telefunctionShield !== null)
  return verifyOuter(telefunctionShield, args)
}

/** Checks a list of arguments: one verifier per argument, or one for the whole list */
type TelefunctionShield = unknown[] | BuiltinShield<unknown>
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

function verifyOuter(shield: TelefunctionShield, args: unknown[]): true | string {
  let verifier: unknown = shield
  if (Array.isArray(shield)) verifier = tupleVerifier(shield)
  return verifyRecursive(verifier, args, '[root]')
}
function verifyRecursive(verifier: unknown, arg: unknown, breadcrumbs: string): true | string {
  if (isVerifier(verifier)) {
    return verifier(arg, breadcrumbs)
  }

  if (isPlainObject(verifier)) {
    const obj = verifier
    return verifyObject(obj, arg, breadcrumbs)
  }

  if (verifier === undefined) {
    return verifyRecursive(shieldType.const(undefined), arg, breadcrumbs)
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

/** The `others` verifier checks the fields that `obj` doesn't declare. */
function verifyObject(
  obj: Record<string, unknown>,
  arg: unknown,
  breadcrumbs: string,
  others?: unknown,
): true | string {
  if (!isPlainObject(arg)) {
    return errorMessage(breadcrumbs, getTypeName(arg), 'object')
  }
  if (isListing()) return listFields(obj, arg, breadcrumbs, others)
  for (const key of unique([...Object.keys(obj), ...Object.keys(arg)])) {
    let verifier = obj[key]
    let keyBreadcrumbs = `${breadcrumbs} > [object: value of key \`${key}\`]`
    if (!Object.hasOwn(obj, key)) {
      if (!others && isKept(obj, key, arg[key])) continue
      verifier = others
      keyBreadcrumbs = sentKeyBreadcrumbs(breadcrumbs, key)
      // A key that the verifier doesn't declare is refused, also if its value is `undefined`
      if (!others && arg[key] === undefined) return `${keyBreadcrumbs} is \`undefined\` but should be missing.`
    }
    const res = verifyRecursive(verifier, Object.hasOwn(arg, key) ? arg[key] : undefined, keyBreadcrumbs)
    if (res !== true) {
      return res
    }
  }
  return true
}

/** Notes the fields that `obj` doesn't declare, for `isKept()`. Never `true`, so that a union asks each of its members. */
function listFields(
  obj: Record<string, unknown>,
  arg: Record<string, unknown>,
  breadcrumbs: string,
  others?: unknown,
): string {
  for (const [key, value] of Object.entries(arg)) {
    if (Object.hasOwn(obj, key)) verifyRecursive(obj[key], value, breadcrumbs)
    else if (others) verifyRecursive(others, value, breadcrumbs)
    else addKept(obj, key, value)
  }
  return `${breadcrumbs} is listed`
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

/** The `rest` verifier checks each element between those of `first` and `last`. */
function tupleVerifier<T = unknown>(
  first: unknown[],
  rest?: unknown,
  last: unknown[] = [],
): BuiltinShield<T> & Verifier {
  const getVerifiers = (input: unknown[]): unknown[] => {
    const restLength = Math.max(input.length - first.length - last.length, 0)
    return [...first, ...Array(restLength).fill(rest), ...last]
  }
  const verifier: Verifier = (input: unknown, breadcrumbs: string) => {
    if (!Array.isArray(input)) {
      return errorMessage(breadcrumbs, getTypeName(input), 'tuple')
    }
    const errorMessages = getVerifiers(input)
      .map((element, i) => verifyRecursive(element, input[i], `${breadcrumbs} > [tuple: element ${i}]`))
      .filter((res) => res !== true)
    return errorMessages[0] ?? true
  }
  verifier.parse = (input, breadcrumbs) => {
    if (!Array.isArray(input)) return verifier(input, breadcrumbs)
    const verifiers = getVerifiers(input)
    return parseItems(input, verifiers.length, (item, i) =>
      parseRecursive(verifiers[i], item, `${breadcrumbs} > [tuple: element ${i}]`),
    )
  }
  verifier.toString = () => StringBetter([...first, ...last])
  return markVerifier<T>(verifier)
}

/** What the `lazy` verifiers returned, per verifier and object, while a union checks its members */
let results: Map<Verifier, Map<object, true | string>> | null = null
/** Each member of a union checks the same objects again: without the shared results, the checks double with each level. */
function shareResults(input: unknown, verifyMembers: () => boolean): boolean {
  if (results !== null || !isObject(input)) return verifyMembers()
  results = new Map()
  try {
    return verifyMembers()
  } finally {
    results = null
  }
}

const shieldType = (() => {
  const or = <T extends BuiltinArg[]>(...elements: T): BuiltinShield<UnwrapBuiltin<T[number]>> => {
    elements.forEach((el, i) => assertBuiltinArg(el, 'or', `argument ${i}`))
    const verifier: Verifier = (input: unknown, breadcrumbs: string) => {
      const verifyMembers = () => elements.some((el) => verifyRecursive(el, input, breadcrumbs) === true)
      if (shareResults(input, verifyMembers)) return true
      return `${breadcrumbs} is of wrong type`
    }
    // The first branch that keeps every field of the input, else the first that accepts it
    verifier.parse = (input, breadcrumbs) => {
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
    return markVerifier<UnwrapBuiltin<T[number]>>(verifier)
  }
  const tuple = <T extends BuiltinArg[]>(...elements: T): BuiltinShield<UnwrapBuiltin<T>> => {
    elements.forEach((el, i) => assertBuiltinArg(el, 'tuple', `argument ${i}`))
    return tupleVerifier<UnwrapBuiltin<T>>(elements)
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
        .map(([key, val]) => verifyRecursive(objectType, val, sentKeyBreadcrumbs(breadcrumbs, key)))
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
        const parsed = parseRecursive(objectType, value, sentKeyBreadcrumbs(breadcrumbs, key))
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

  /** The `entries` verifier checks what iterating the collection yields */
  const collection = <T>(
    name: 'map' | 'set',
    Collection: new (entries: any) => Iterable<unknown>,
    entries: BuiltinArg,
  ): BuiltinShield<T> => {
    const verifier: Verifier = (input: unknown, breadcrumbs: string) => {
      if (!(input instanceof Collection)) return errorMessage(breadcrumbs, getTypeName(input), name)
      return verifyRecursive(entries, [...input], breadcrumbs)
    }
    verifier.parse = (input, breadcrumbs) => {
      if (!(input instanceof Collection)) return verifier(input, breadcrumbs)
      const parsed = parseRecursive(entries, [...input], breadcrumbs)
      if (parsed === true || typeof parsed === 'string') return parsed
      return { value: new Collection(parsed.value), exact: parsed.exact }
    }
    verifier.toString = () => `${name}<${StringBetter(entries)}>`
    return markVerifier<T>(verifier)
  }
  const map = <K extends BuiltinArg, V extends BuiltinArg>(keyType: K, valueType: V) => {
    assertBuiltinArg(keyType, 'map', 'argument 0')
    assertBuiltinArg(valueType, 'map', 'argument 1')
    return collection<Map<UnwrapBuiltin<K>, UnwrapBuiltin<V>>>('map', Map, array(tuple(keyType, valueType)))
  }
  const set = <T extends BuiltinArg>(valueType: T) => {
    assertBuiltinArg(valueType, 'set', 'argument')
    return collection<Set<UnwrapBuiltin<T>>>('set', Set, array(valueType))
  }

  const const_ = <T extends Readonly<number> | Readonly<string> | Readonly<boolean> | bigint | undefined | null>(
    val: T,
  ): BuiltinShield<T> => {
    const verifier: Verifier = (input: unknown, breadcrumbs: string) => {
      if (input === val) return true
      let is = getTypeName(input)
      if (!isObject(input) && !isProduction()) is = String(input)
      return errorMessage(breadcrumbs, is, String(val))
    }
    verifier.toString = () => StringBetter(val)
    return markVerifier<T>(verifier)
  }

  const leafShield = <T>(name: string, check: (input: unknown) => boolean): BuiltinShield<T> => {
    const verifier: Verifier = (input: unknown, breadcrumbs: string) =>
      check(input) ? true : errorMessage(breadcrumbs, getTypeName(input), name)
    verifier.toString = () => name
    return markVerifier<T>(verifier)
  }

  const string = leafShield<string>('string', (input) => typeof input === 'string')
  const number = leafShield<number>('number', (input) => typeof input === 'number')
  const boolean = leafShield<boolean>('boolean', (input) => input === true || input === false)
  const bigint = leafShield<bigint>('bigint', (input) => typeof input === 'bigint')
  const date = leafShield<Date>(
    'date',
    (input) => typeof input === 'object' && input !== null && input.constructor === Date,
  )
  const regExp = leafShield<RegExp>('regExp', (input) => input instanceof RegExp)
  const uint8Array = leafShield<Uint8Array>('uint8Array', (input) => input instanceof Uint8Array)
  const file = leafShield<File>('file', (input) => input instanceof File || isLazyFile(input))
  const blob = leafShield<Blob>('blob', (input) => input instanceof Blob || isLazyBlob(input))
  const readableStream = leafShield<ReadableStream>('readableStream', (input) => input instanceof ReadableStream)
  const function_ = leafShield<Function>('function', isCallable)
  // `t.any` models TypeScript's `any` (verified in shield.spec.ts)
  const any = leafShield<ReturnType<typeof JSON.parse>>('any', () => true)
  // Matches TypeScript's `never`: no runtime value is permitted. Emitted by the generator
  // for positions whose type resolves to `never` (e.g. `ChannelData<never>` when a direction
  // is disabled). A malicious non-TS client bypassing the typed API gets rejected here.
  const never_ = leafShield<never>('never', () => false)

  return {
    string,
    number,
    boolean,
    bigint,
    date,
    regExp,
    uint8Array,
    file,
    blob,
    readableStream,
    function: function_,
    array,
    map,
    set,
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

// Only generated code uses these: they aren't part of the TypeScript type of `shield.type`
registerShieldType('nonNullish', (input) => input !== undefined && input !== null)
registerShieldType('nonPrimitive', isObjectOrFunction)
Object.assign(shieldType, {
  template(texts: string[], placeholders: string[]) {
    const verifier: Verifier = (input, breadcrumbs) => {
      if (typeof input === 'string' && isOfTemplate(input, texts, placeholders)) return true
      return errorMessage(breadcrumbs, getTypeName(input), texts.join('…'))
    }
    return markVerifier(verifier)
  },
  /** `define()` runs at the first check: until then, a type that contains itself isn't defined yet. */
  lazy(define: () => unknown) {
    let type: unknown
    const verifier: Verifier = (input, breadcrumbs) => {
      type ??= define()
      if (results === null || !isObject(input)) return verifyRecursive(type, input, breadcrumbs)
      const resultsOfType = getOrCreate(results, verifier, () => new Map())
      return getOrCreate(resultsOfType, input, () => verifyRecursive(type, input, breadcrumbs))
    }
    return markVerifier(verifier)
  },
  openTuple: tupleVerifier,
  openObject: (fields: Record<string, unknown>, others: unknown) =>
    markVerifier((input, breadcrumbs) => verifyObject(fields, input, breadcrumbs, others)),
})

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

/** A key the client chose can hold a secret, as a value can: messages name neither in production. */
function sentKeyBreadcrumbs(breadcrumbs: string, key: string): string {
  if (isProduction()) return `${breadcrumbs} > [object: value of a key]`
  return `${breadcrumbs} > [object: value of key \`${key}\`]`
}

function errorMessage(breadcrumbs: string, is: string, should: string) {
  assert(breadcrumbs.startsWith('[root]'))
  return `${breadcrumbs} is \`${is}\` but should be \`${should}\`.`
}

type Verifier = ((input: unknown, breadcrumbs: string) => true | string) & {
  [isVerifierKey]?: true
  /** Unlike the verifier, drops the fields of objects that the verifier doesn't declare */
  parse?: (input: unknown, breadcrumbs: string) => Parsed
}

function isVerifier(thing: unknown): thing is Verifier {
  return (thing as any) && (thing as any)[isVerifierKey] === true
}
function markVerifier<T = unknown>(verifier: Verifier): BuiltinShield<T> & Verifier {
  assert(isCallable(verifier))
  return Object.assign(verifier, {
    [isVerifierKey]: true as const,
    '~standard': {
      version: 1 as const,
      vendor: 'telefunc',
      validate(value: unknown) {
        const parsed = parseRecursive(verifier, value, '[root]')
        if (typeof parsed === 'string') return { issues: [{ message: parsed }] }
        return { value: (parsed === true ? value : parsed.value) as T }
      },
    },
  })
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
    if (thing instanceof Map) {
      return 'map'
    }
    if (thing instanceof Set) {
      return 'set'
    }
    if (thing instanceof RegExp) {
      return 'regExp'
    }
    if (thing instanceof Uint8Array) {
      return 'uint8Array'
    }
  }

  return typeof thing
}

// === Return & argument shields ===

/** Where a value holds functions, or objects such as channels, whose data needs shields. Generated code defines it. */
type Place = {
  /** The value is such a function or object */
  shields?: ShieldMap
  /** The value is one of several objects */
  shapes?: Shape[]
  fields?: Record<string, PlaceReference>
  /** What `fields` doesn't list: the elements of a list, a `Map` or a `Set`, or the values of a dictionary */
  others?: PlaceReference[]
}
/** `when` checks the fields that tell the shapes apart. */
type Shape = { when: Record<string, unknown>; place: PlaceReference }
/** A function, because a type can contain itself */
type PlaceReference = () => Place

/** Called by generated code at module load */
function __applyReturnShields(telefunction: ShieldedFunction, place: Place) {
  telefunction[returnShieldsKey] = place
}

/** Called by generated code at module load */
function __applyArgumentShields(telefunction: ShieldedFunction, place: Place) {
  telefunction[argumentShieldsKey] = place
}

/** Called after a telefunction returns: the serializer looks its functions and channels up in the result. */
function resolveReturnShields(result: unknown, telefunction: ShieldedFunction): ValueShields {
  return resolveShields(result, telefunction[returnShieldsKey])
}

/** Called while `args` hold a placeholder for each function: the reviver looks the placeholders up in the result. */
function resolveArgumentShields(args: unknown[], telefunction: ShieldedFunction): ValueShields {
  return resolveShields(args, telefunction[argumentShieldsKey])
}

function resolveShields(root: unknown, rootPlace: Place | undefined): ValueShields {
  const valueShields: ValueShields = new WeakMap()
  if (rootPlace) addPlace(root, rootPlace, valueShields)
  return valueShields
}

function addPlace(value: unknown, place: Place, valueShields: ValueShields): void {
  if (!isObjectOrFunction(value)) return
  const places = valueShields.get(value) ?? new Set<Place>()
  // An object can be at several places, and it can contain itself
  if (places.has(place)) return
  places.add(place)
  valueShields.set(value, places)
  const { shapes = [], fields = {}, others = [] } = place
  for (const shape of findShapes(value, shapes)) addPlace(value, shape.place(), valueShields)
  for (const [key, field] of Object.entries(fields)) {
    if (Object.hasOwn(value, key)) addPlace(Reflect.get(value, key), field(), valueShields)
  }
  for (const other of others) {
    for (const element of readOthers(value, fields)) addPlace(element, other(), valueShields)
  }
}

/** All shapes if `value` has none of them: a function never goes without a check. */
function findShapes(value: object, shapes: Shape[]): Shape[] {
  const found = shapes.filter(({ when }) =>
    Object.entries(when).every(([key, verifier]) => {
      return verifyRecursive(verifier, Reflect.get(value, key), '[root]') === true
    }),
  )
  if (found.length === 0) return shapes
  return found
}

function readOthers(value: object, fields: object): unknown[] {
  if (value instanceof Map || value instanceof Set) return [...value]
  const others = Object.entries(value).filter(([key]) => !Object.hasOwn(fields, key))
  return others.map(([, other]) => other)
}
