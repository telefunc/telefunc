export { getContext }
export { provideTelefuncContext }
export { PROVIDED_CONTEXT }
export { WITHHELD_CONTEXT }
export { composeContext }
export type { Telefunc }

import { assert, assertUsage } from '../../../utils/assert.js'
import { isCallable } from '../../../utils/isCallable.js'
import { isObject } from '../../../utils/isObject.js'
import {
  getRawContext,
  getScopedContext,
  restoreContext,
  runProvidedContext,
  enterProvidedContext,
  isAsyncMode,
} from './context.js'
import type { Context } from './context.js'
import { REQUEST_CONTEXT } from './requestContext.js'
import type { RequestContext } from './requestContext.js'
import type { Telefunc } from './TelefuncNamespace.js'

const PROVIDED_CONTEXT: unique symbol = Symbol.for('telefunc.providedContext')
/** Set where a server-side callback delivers other users' messages (`withoutContext()`). */
const WITHHELD_CONTEXT: unique symbol = Symbol.for('telefunc.withheldContext')

function getContext<Context extends object = Telefunc.Context>(): Context & TelefuncBuiltins {
  const raw = getRawContext()
  assertUsage(
    !raw?.[WITHHELD_CONTEXT],
    "[getContext()] A server-side callback that delivers other users' messages has no context: read the context before you subscribe",
  )
  if (!raw) {
    if (isAsyncMode()) {
      assertUsage(false, '[getContext()] Make sure to call provideTelefuncContext() before calling getContext()')
    }
    assertUsage(false, '[getContext()] Cannot access context object, see https://telefunc.com/getContext#access')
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
  if (fn) return runProvidedContext(composeContext(getScopedContext(), context), fn)
  assertUsage(
    isAsyncMode(),
    '[provideTelefuncContext(context, fn)] Argument `fn` missing, see https://telefunc.com/migration/provideTelefuncContext',
  )
  enterProvidedContext(composeContext(getScopedContext(), context))
}

/** A new scope keeps every key of `parent`: its provided fields are merged with `provided`, and `request` replaces its request. */
function composeContext(parent: Context | null, provided?: object | null, request?: RequestContext): Context {
  const next: Context = parent ? { ...parent } : {}
  if (provided != null || request !== undefined) delete next[WITHHELD_CONTEXT]
  if (provided != null) {
    const outerProvided = parent?.[PROVIDED_CONTEXT] as object | undefined
    next[PROVIDED_CONTEXT] = outerProvided ? { ...outerProvided, ...provided } : provided
  }
  if (request !== undefined) next[REQUEST_CONTEXT] = request
  return next
}
