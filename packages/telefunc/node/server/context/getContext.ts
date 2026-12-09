export { getContext }
export { provideTelefuncContext }
export { PROVIDED_CONTEXT }
export { composeContext }
export type { Telefunc }

import { assert, assertUsage, assertWarning } from '../../../utils/assert.js'
import { isCallable } from '../../../utils/isCallable.js'
import { isObject } from '../../../utils/isObject.js'
import { getRawContext, getParentContext, restoreContext, enterContext } from './context.js'
import type { Context } from './context.js'
import { REQUEST_CONTEXT } from './requestContext.js'
import type { RequestContext } from './requestContext.js'
import type { Telefunc } from './TelefuncNamespace.js'
import { isDenoAsyncHooksDisabled } from '../../../workarounds/denoSyncContext.js'

const PROVIDED_CONTEXT: unique symbol = Symbol.for('telefunc.providedContext')

function getContext<Context extends object = Telefunc.Context>(): Context & TelefuncBuiltins {
  const raw = getRawContext()
  if (!raw) {
    assertUsage(
      !isDenoAsyncHooksDisabled(),
      "[getContext()] Cannot access context object: Telefunc doesn't use AsyncLocalStorage on Deno (https://github.com/denoland/deno/issues/37184), so call getContext() before any await, see https://telefunc.com/getContext#access",
    )
    assertUsage(
      false,
      '[getContext()] Make sure to call provideTelefuncContext() or pass context to serve() before calling getContext(), see https://telefunc.com/getContext#access',
    )
  }
  const providedContext = (raw[PROVIDED_CONTEXT] ?? {}) as Context
  assert(isObject(providedContext))

  const reqCtx = raw[REQUEST_CONTEXT] as RequestContext | undefined
  if (!reqCtx) return { onClose: () => {}, signal: new AbortController().signal, ...providedContext }

  let signal: AbortSignal | undefined
  return {
    onClose: (cb: () => void) => reqCtx.onClose(() => restoreContext(raw, cb)),
    get signal() {
      return signal ?? reqCtx.signal
    },
    set signal(value: AbortSignal) {
      signal = value
    },
    ...providedContext,
  }
}

type TelefuncBuiltins = {
  /** Register a callback that fires when the request lifecycle ends for any reason
   *  (response sent, stream complete, or client disconnect). Fires exactly once. */
  onClose: (cb: () => void) => void
  /** AbortSignal that fires when the request lifecycle ends. Same timing as onClose. */
  signal: AbortSignal
}

function provideTelefuncContext<Context extends object = Telefunc.Context>(context: Context): void
function provideTelefuncContext<Context extends object, Result>(context: Context, fn: () => Result): Result
function provideTelefuncContext(context: object, fn?: () => unknown): unknown {
  /* TO-DO/eventually: check whether it's possible to deprecate Async Hooks for Nuxt.
  assertWarning(false, 'provideTelefuncContext() is deprecated', { onlyOnce: true })
  */
  assertUsage(isObject(context), '[provideTelefuncContext()] Argument `context` should be an object')
  assertUsage(
    arguments.length === 1 || isCallable(fn),
    '[provideTelefuncContext(context, fn)] Argument `fn` should be a function',
  )
  if (fn) return restoreContext(composeContext(context), fn)
  enterContext({ [PROVIDED_CONTEXT]: context })
  assertWarning(
    false,
    '[provideTelefuncContext(context)] Calling provideTelefuncContext() without a callback is deprecated, does not reach serve(), and can leak across requests; pass a callback: provideTelefuncContext(context, fn), see https://telefunc.com/migration/provideTelefuncContext',
    { onlyOnce: true },
  )
}

/** A new scope keeps the keys of the current one: `provided` adds to its provided context and overrides its keys. */
function composeContext(provided: object | null | undefined): Context {
  const parent = getParentContext()
  const context: Context = { ...parent }
  if (provided) {
    const parentProvided = parent?.[PROVIDED_CONTEXT] as object | undefined
    context[PROVIDED_CONTEXT] = parentProvided ? mergeProperties(parentProvided, provided) : provided
  }
  return context
}

// Keeps getters, which `getContext()` reads on each call.
function mergeProperties(target: object, source: object): object {
  return Object.defineProperties(
    {},
    { ...Object.getOwnPropertyDescriptors(target), ...Object.getOwnPropertyDescriptors(source) },
  )
}
