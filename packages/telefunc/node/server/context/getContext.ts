export { getContext }
export { provideTelefuncContext }
export { PROVIDED_CONTEXT }
export type { Telefunc }

import { assert, assertUsage, assertWarning } from '../../../utils/assert.js'
import { isCallable } from '../../../utils/isCallable.js'
import { isObject } from '../../../utils/isObject.js'
import { getRawContext, provideContext, restoreContext, isAsyncMode } from './context.js'
import { REQUEST_CONTEXT } from './requestContext.js'
import type { RequestContext } from './requestContext.js'
import type { Telefunc } from './TelefuncNamespace.js'

const PROVIDED_CONTEXT: unique symbol = Symbol.for('telefunc.providedContext')

function getContext<Context extends object = Telefunc.Context>(): Context & TelefuncBuiltins {
  const raw = getRawContext()
  if (!raw) {
    if (isAsyncMode()) {
      assertUsage(false, '[getContext()] Make sure to call provideTelefuncContext() before calling getContext()')
    }
    assertUsage(false, '[getContext()] Cannot access context object, see https://telefunc.com/getContext#access')
  }
  const providedContext = (raw[PROVIDED_CONTEXT] ?? {}) as Context
  assert(isObject(providedContext))

  const reqCtx = raw[REQUEST_CONTEXT] as RequestContext | undefined
  if (!reqCtx) {
    // SSR — no request context available
    return { onClose: () => {}, signal: new AbortController().signal, ...providedContext }
  }

  return {
    onClose(cb: () => void) {
      assertRequestSignalFlag()
      reqCtx.onClose(() => restoreContext(raw, cb))
    },
    get signal() {
      assertRequestSignalFlag()
      return reqCtx.signal
    },
    set signal(value: AbortSignal) {
      // Assigning a custom signal replaces the built-in on this context.
      Object.defineProperty(this, 'signal', { value, writable: true, enumerable: true, configurable: true })
    },
    ...providedContext,
  }
}

function assertRequestSignalFlag(): void {
  const { Cloudflare } = globalThis as { Cloudflare?: { compatibilityFlags?: Record<string, boolean> } }
  assertWarning(
    Cloudflare?.compatibilityFlags?.enable_request_signal !== false,
    'On this Cloudflare Worker, `context.signal` and `context.onClose()` miss client disconnects before the telefunction answers. In Wrangler, set `compatibility_date` to `2026-11-17` or later. To keep an earlier date, add `enable_request_signal` to `compatibility_flags`. Remove `disable_request_signal` if set. See https://telefunc.com/onClose#context-signal',
    { onlyOnce: true },
  )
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
  if (fn) return restoreContext({ [PROVIDED_CONTEXT]: context }, fn)
  assertUsage(
    isAsyncMode(),
    '[provideTelefuncContext(context, fn)] Argument `fn` missing, see https://telefunc.com/migration/provideTelefuncContext',
  )
  provideContext(context)
}
