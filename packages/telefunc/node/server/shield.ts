export { shield }
export { getShieldLayers, getShieldedHandler }
export { __applyShield, shieldType }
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

import { formatTelefuncId } from '../../shared/TelefuncId.js'
import { assert, assertUsage, assertWarning } from '../../utils/assert.js'
import { isCallable } from '../../utils/isCallable.js'
import { isObjectOrFunction } from '../../utils/isObjectOrFunction.js'
import { isPlainObject } from '../../utils/isPlainObject.js'
import { isProduction } from '../../utils/isProduction.js'
import { unique } from '../../utils/unique.js'
import { get } from '../../utils/get.js'
import { fromPathKey } from '../../utils/pathKey.js'
import { isLazyFile, isLazyBlob } from '../../wire-protocol/values/LazyFile.js'
import { isAsyncGenerator } from '../../utils/isAsyncGenerator.js'
import { isPromise } from '../../utils/isPromise.js'
import { objectAssign } from '../../utils/objectAssign.js'
import { getGlobalObject } from '../../utils/getGlobalObject.js'
import { ShieldValidationError } from '../../shared/ShieldValidationError.js'
import { getRawContext, restoreContext, type Context } from './context/context.js'
import {
  assertShieldArg,
  formatIssues,
  isStandardSchema,
  validateArgumentsSyncOrAsync,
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
type ShieldValidatorCtx = { telefunctionName: string; telefuncFilePath: string; shieldErrors: ShieldLogConfig }

/** Structured shield-error detail — `logShieldError` owns the message formatting so every
 *  caller passes only the parts it has context for. */
type ShieldErrorDetail = {
  telefunctionName: string
  telefuncFilePath: string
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
const AsyncFunction = (async () => {}).constructor
const AsyncGeneratorFunction = async function* () {}.constructor

// An always-successful schema can validate any legacy argument slot.
type BuiltinShield<T> = StandardSchemaV1<T, T> & { [isVerifierKey]: true } & (0 extends 1 & T
    ? { '~standard': { validate: (value: unknown) => StandardSchemaV1.SuccessResult<T> } }
    : [T] extends [null | undefined]
      ? unknown
      : T)
type BuiltinTuple<T extends unknown[]> = BuiltinShield<T> & { [isVerifierTupleKey]: true }
type LegacyShieldArgs<Args extends unknown[]> = [
  ...{ [I in keyof Args]: Args[I] | BuiltinShield<Args[I]> | BuiltinShield<any> },
] & { '~standard'?: never }
type UnwrapBuiltin<T> = 0 extends 1 & T
  ? T
  : T extends StandardSchemaV1<infer Value, unknown> & { [isVerifierKey]: true }
    ? Value
    : T extends readonly unknown[]
      ? { [K in keyof T]: UnwrapBuiltin<T[K]> }
      : T extends Record<string, unknown>
        ? OptionalUndefined<{ -readonly [K in keyof T]: UnwrapBuiltin<T[K]> }>
        : T

// Legacy handlers can declare omittable fields as required fields whose types include undefined.
type LegacyRequiredFields<T> = T extends readonly unknown[]
  ? { [K in keyof T]: LegacyRequiredFields<T[K]> }
  : T extends Record<string, unknown>
    ? { [K in keyof T]: LegacyRequiredFields<T[K]> } & Record<keyof T, unknown>
    : T

// With exactOptionalPropertyTypes, an optional annotation needn't include an explicit undefined.
type LegacyOptionalFields<T> = T extends readonly unknown[]
  ? { [K in keyof T]: LegacyOptionalFields<T[K]> }
  : T extends Record<string, unknown>
    ? { [K in keyof T]: LegacyOptionalFields<{} extends Pick<T, K> ? Exclude<T[K], undefined> : T[K]> }
    : T

type TelefunctionReturn = PromiseLike<unknown> | AsyncGenerator<unknown, any, any>
/** What a shielded telefunction returns: a promise, or the async generator of its `async function*`. A stream that is
 *  also an async generator, such as LangChain's `IterableReadableStream`, has its own methods once awaited. */
type ShieldedReturn<Return> = Return extends PromiseLike<unknown>
  ? Promise<Awaited<Return>>
  : Return extends ReadableStream<unknown>
    ? Promise<Return>
    : Return extends AsyncGenerator<infer Y, infer R, infer N>
      ? AsyncGenerator<Y, R, N>
      : Promise<Awaited<Return>>
// An object field may be omitted when both the handler and the shield accept undefined
type OptionalFieldKeys<Arg, ShieldArg> = {
  [K in keyof Arg & keyof ShieldArg]-?: undefined extends Arg[K] ? (undefined extends ShieldArg[K] ? K : never) : never
}[keyof Arg & keyof ShieldArg]
type IsUnion<T, Whole = T> = T extends unknown ? ([Whole] extends [T] ? false : true) : never
type OptionalFields<Arg, ShieldArg> = 0 extends 1 & ShieldArg
  ? Arg
  : true extends IsUnion<ShieldArg>
    ? Arg
    : Arg extends object
      ? [OptionalFieldKeys<Arg, ShieldArg>] extends [never]
        ? Arg
        : OptionalUndefined<Arg, OptionalFieldKeys<Arg, ShieldArg>>
      : Arg
type OptionalArguments<Args extends unknown[], ShieldArgs extends unknown[]> = {
  [I in keyof Args]: I extends keyof ShieldArgs ? OptionalFields<Args[I], ShieldArgs[I]> : Args[I]
}
type WidenOptionalFields<F extends (...args: any[]) => unknown, ShieldArgs extends unknown[]> = F extends (
  this: infer This,
  ...args: infer Args
) => infer Return
  ? OptionalArguments<Args, ShieldArgs> extends Args
    ? F
    : F & ((this: This, ...args: OptionalArguments<Args, ShieldArgs>) => Return)
  : F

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
    // A spread array of schemas, with no fixed length, has no parameter list to check calls against
    handler: number extends ShieldArgs['length'] ? never : (this: This, ...args: InferOutputs<ShieldArgs>) => Return,
  ]
): (this: This, ...args: InferInputs<ShieldArgs>) => ShieldedReturn<Return>
/** @deprecated Pass the types first, and export the telefunction that `shield()` returns: `export const onNewTodo = shield([shield.type.string], async (text) => {})` */
// `A` keeps the three type arguments that callers pass explicitly.
function shield<
  A extends unknown[],
  const TelefunctionArguments extends [...A],
  Telefunction extends (...args: LegacyRequiredFields<UnwrapBuiltin<TelefunctionArguments>>) => unknown,
>(
  telefunction: Telefunction,
  telefunctionShield: LegacyShieldArgs<TelefunctionArguments> | BuiltinTuple<TelefunctionArguments>,
): Telefunction
function shield<
  A extends unknown[],
  const TelefunctionArguments extends [...A],
  Telefunction extends (...args: LegacyOptionalFields<UnwrapBuiltin<TelefunctionArguments>>) => unknown,
>(telefunctionShield: LegacyShieldArgs<TelefunctionArguments>, telefunction: Telefunction): Telefunction
function shield<
  A extends unknown[],
  const TelefunctionArguments extends [...A],
  Telefunction extends (...args: LegacyRequiredFields<UnwrapBuiltin<TelefunctionArguments>>) => unknown,
>(
  telefunctionShield: LegacyShieldArgs<TelefunctionArguments>,
  telefunction: Telefunction,
): WidenOptionalFields<Telefunction, UnwrapBuiltin<TelefunctionArguments>>
function shield(...args: unknown[]): Function {
  const [arg1, arg2] = args
  if (args.length === 2 && isTelefunction(arg1)) {
    assertUsage(
      !isStandardSchema(arg2) || isVerifier(arg2),
      '[shield(telefunction, schema)] Pass the schemas before the telefunction, for example `shield(z.string(), async (name) => {})`. See https://telefunc.com/shield',
    )
    assertUsage(
      Array.isArray(arg2) || isVerifierTuple(arg2),
      '[shield(telefunction, args)] `args` should be an array. Example of correct usage: `shield(telefunction, [shield.type.string])`. Example of wrong usage: `shield(telefunction, shield.type.string)`.',
    )
    assertWarning(
      false,
      '[shield(telefunction, [...])] Deprecated: pass the types first, and export the telefunction that shield() returns, for example `export const onNewTodo = shield([shield.type.string], async (text) => {})`. See https://telefunc.com/shield',
      { onlyOnce: true },
    )
    const verifier = Array.isArray(arg2) ? shieldType.tuple(...arg2) : arg2
    installShield(arg1, verifier)
    const wrapper = shieldWrappers.get(arg1)
    if (wrapper) {
      const first = wrapper.layers[0]
      const layers = first?.kind === 'types' && first.legacy ? wrapper.layers.slice(1) : wrapper.layers
      shieldWrappers.set(arg1, {
        handler: wrapper.handler,
        layers: [{ kind: 'types', verifier, legacy: true }, ...layers],
      })
    }
    return arg1
  }
  if (args.length === 2 && Array.isArray(arg1) && !isStandardSchema(arg1) && isTelefunction(arg2)) {
    return shieldWithTypes(arg2, arg1)
  }
  return shieldWithSchemas(args)
}

namespace shield {
  /** The validated TypeScript type of a schema, a `shield.type.*` validator, or a `{ field: schema }` map. */
  export type infer<T extends ShieldArg> = InferOutput<T>
}

function isTelefunction(thing: unknown): thing is Telefunction {
  return isCallable(thing) && !isVerifier(thing) && !isStandardSchema(thing)
}

function installShield(telefunction: Telefunction, telefunctionShield: TelefunctionShield) {
  ;(telefunction as any)[shieldKey] = telefunctionShield
}

function shieldWithTypes(handler: Telefunction, telefunctionShield: unknown[]): Function {
  // Built once, as `verifyOuter()` would build the tuple of an array on each call
  const verifier = shieldType.tuple(...telefunctionShield)
  const rawHandler = getShieldedHandler(handler)
  const isAsyncHandler = rawHandler instanceof AsyncFunction
  const isAsyncGeneratorHandler = rawHandler instanceof AsyncGeneratorFunction
  function reject(error: unknown) {
    const rejected = Promise.reject(error)
    return isAsyncHandler ? rejected : isAsyncGeneratorHandler ? toAsyncGenerator(rejected) : toCallResult(rejected)
  }
  const telefunction = function (this: unknown, ...args: unknown[]) {
    let verified: true | string
    try {
      verified = verifyOuter(verifier, args)
    } catch (error) {
      return reject(error)
    }
    if (verified !== true) return reject(new ShieldValidationError(verified))
    return handler.apply(this, args)
  }
  registerWrapper(telefunction, handler, { kind: 'types', verifier })
  // Keep the handler's own properties, such as the `cache` of a memoized function
  for (const key of Reflect.ownKeys(handler)) {
    const isInternal = typeof key === 'string' && key.startsWith('__telefunc_')
    if (!isInternal && !Object.hasOwn(telefunction, key)) {
      Object.defineProperty(telefunction, key, {
        enumerable: Object.prototype.propertyIsEnumerable.call(handler, key),
        configurable: true,
        get: () => (handler as any)[key],
        set: (value) => {
          ;(handler as any)[key] = value
        },
      })
    }
  }
  // A telefunction exported as it is, with `shield([...], telefunction)` as a statement of its own, keeps its shield
  if (!shieldWrappers.has(handler)) installShield(handler, verifier)
  installShield(telefunction, verifier)
  return telefunction
}

function shieldWithSchemas(args: unknown[]): Function {
  const handler = args.pop()
  assertUsage(
    isCallable(handler) && !isStandardSchema(handler),
    '[shield()] The last argument should be the telefunction, for example `shield(z.string(), async (name) => {})`. See https://telefunc.com/shield',
  )
  assertUsage(
    args.length > 0,
    '[shield()] Pass at least one schema before the telefunction; a telefunction without arguments needs no shield(). See https://telefunc.com/shield',
  )
  args.forEach((shieldArg, i) => assertShieldArg(shieldArg, `argument ${i}`))
  const shieldArgs = args as ShieldArg[]
  const rawHandler = getShieldedHandler(handler)
  const isAsyncHandler = rawHandler instanceof AsyncFunction
  const isAsyncGeneratorHandler = rawHandler instanceof AsyncGeneratorFunction
  const defer = isAsyncGeneratorHandler ? toAsyncGenerator : toCallResult
  const telefunction = function (this: unknown, ...telefunctionArgs: unknown[]) {
    const context = getRawContext()
    const validated = validateArgumentsSyncOrAsync(shieldArgs, telefunctionArgs)
    if (isAsyncHandler) return validateAndCall(context, validated, handler, this)
    if (isPromise(validated)) return defer(validateAndCall(context, validated, handler, this))
    if (validated.issues !== undefined) {
      return defer(Promise.reject(new ShieldValidationError(formatIssues(validated.issues))))
    }
    try {
      const returned = handler.apply(this, validated.value)
      return isPureAsyncGenerator(returned) ? returned : Promise.resolve(returned)
    } catch (error) {
      return defer(Promise.reject(error))
    }
  }
  return registerWrapper(telefunction, handler, { kind: 'schemas', shieldArgs })
}

type ShieldLayer =
  | { kind: 'types'; verifier: TelefunctionShield; legacy?: true }
  | { kind: 'schemas'; shieldArgs: readonly ShieldArg[] }
type ShieldWrapper = {
  handler: Function
  layers: readonly ShieldLayer[]
}
const { shieldWrappers } = getGlobalObject('shield.ts', {
  shieldWrappers: new WeakMap<Function, ShieldWrapper>(),
})

/** `runTelefunc()` validates a call from a client with every layer, then calls the handler that the telefunction wraps. */
function registerWrapper(telefunction: Function, handler: Function, layer: ShieldLayer): Function {
  Object.defineProperty(telefunction, 'name', { value: handler.name })
  Object.defineProperty(telefunction, 'length', { value: handler.length })
  const inner = shieldWrappers.get(handler)
  shieldWrappers.set(telefunction, {
    handler: inner ? inner.handler : handler,
    layers: inner ? [layer, ...inner.layers] : [layer],
  })
  return telefunction
}

function getShieldLayers(telefunction: Telefunction): readonly ShieldLayer[] | undefined {
  return shieldWrappers.get(telefunction)?.layers
}

function getShieldedHandler(telefunction: Telefunction): Function {
  return shieldWrappers.get(telefunction)?.handler ?? telefunction
}

function isPureAsyncGenerator(value: unknown): boolean {
  return (
    isAsyncGenerator(value) &&
    !isPromise(value) &&
    !(typeof ReadableStream !== 'undefined' && value instanceof ReadableStream)
  )
}

function toAsyncGenerator(result: Promise<unknown>) {
  return attachGenerator({}, result)
}

/** Lets a caller await or iterate when validation is async or the call fails before its return shape is known. */
function toCallResult(result: Promise<unknown>) {
  return attachGenerator(result, result)
}

function attachGenerator<Target extends object>(target: Target, result: Promise<unknown>) {
  // Whoever awaits or iterates the result gets its error, however late they start
  result.catch(noop)
  let generator: AsyncGenerator<unknown> | undefined
  function step<T>(advance: (generator: AsyncGenerator<unknown>) => Promise<T>): Promise<T> {
    return generator ? advance(generator) : stepOnceResolved(getRawContext(), advance)
  }
  async function stepOnceResolved<T>(
    context: Context | null,
    advance: (generator: AsyncGenerator<unknown>) => Promise<T>,
  ): Promise<T> {
    const resolved = (generator = await getGenerator(result))
    // We restore the caller's context because the step waited for the call, outside of the caller's synchronous call
    return context ? restoreContext(context, () => advance(resolved)) : advance(resolved)
  }
  objectAssign(target, {
    next: (...args: [] | [unknown]) => step((g) => g.next(...args)),
    return: (value?: unknown) => step((g) => g.return(value)),
    throw: (err?: unknown) => step((g) => g.throw(err)),
    [Symbol.asyncDispose]: async () => {
      await step((g) => g.return(undefined))
    },
    [Symbol.asyncIterator]: () => target,
  })
  return target
}

async function validateAndCall(
  context: Context | null,
  validation: ReturnType<typeof validateArgumentsSyncOrAsync>,
  handler: Function,
  thisArg: unknown,
) {
  const validated = await validation
  if (validated.issues !== undefined) throw new ShieldValidationError(formatIssues(validated.issues))
  const callHandler = () => handler.apply(thisArg, validated.value)
  // We restore the caller's context because the handler starts after validation, outside of the caller's synchronous call
  return context ? restoreContext(context, callHandler) : callHandler()
}

function noop() {}

async function getGenerator(result: Promise<unknown>): Promise<AsyncGenerator<unknown>> {
  const returned = await result
  assertUsage(isAsyncGenerator(returned), '`for await...of` can only be used on an async generator telefunction')
  return returned
}

/** Called by generated code at module load: installs the shield generated from the telefunction's TypeScript types. */
function __applyShield(telefunction: Telefunction, telefunctionShield: unknown[]) {
  // The user's shield() validates the arguments
  if (getShieldLayers(telefunction) || getTelefunctionShield(telefunction)) return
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
    const res = verifyRecursive(obj[key], arg[key], `${breadcrumbs} > [object: value of key \`${key}\`]`)
    if (res !== true) {
      return res
    }
  }
  return true
}

const shieldType = (() => {
  const or = <T extends unknown[]>(...elements: T): BuiltinShield<UnwrapBuiltin<T[number]>> => {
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
  const tuple = <T extends unknown[]>(...elements: T): BuiltinTuple<UnwrapBuiltin<T>> => {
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
  const array = <T>(arrayType: T): BuiltinShield<UnwrapBuiltin<T>[]> => {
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
  const object = <T>(objectType: T): BuiltinShield<Record<string, UnwrapBuiltin<T>>> => {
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
