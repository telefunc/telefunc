export { getContext }
export { provideTelefuncContext }
export { PROVIDED_CONTEXT }
export { composeContext }
export { withoutContext }
export type { Telefunc }

import { assert, assertUsage } from '../../../utils/assert.js'
import { isCallable } from '../../../utils/isCallable.js'
import { isObject } from '../../../utils/isObject.js'
import { getRawContext, restoreContext } from './context.js'
import type { Context } from './context.js'
import { REQUEST_CONTEXT } from './requestContext.js'
import type { RequestContext } from './requestContext.js'
import type { Telefunc } from './TelefuncNamespace.js'

const PROVIDED_CONTEXT: unique symbol = Symbol.for('telefunc.providedContext')
/** Set where `getContext()` throws: in listeners, and in functions that a telefunction returned. */
const WITHHELD_CONTEXT: unique symbol = Symbol.for('telefunc.withheldContext')

function getContext<Context extends object = Telefunc.Context>(): Context & Omit<TelefuncBuiltins, keyof Context> {
  const raw = getRawContext()
  assertUsage(
    !raw?.[WITHHELD_CONTEXT],
    '[getContext()] There is no context in a server-side listener, or in a function that your telefunction returned: call getContext() in the telefunction, and keep what you need in a variable, see https://telefunc.com/getContext#access',
  )
  assertUsage(
    raw,
    '[getContext()] Make sure to call provideTelefuncContext() or pass context to serve() before calling getContext(), see https://telefunc.com/getContext#access',
  )
  const providedContext = (raw[PROVIDED_CONTEXT] ?? {}) as Context
  assert(isObject(providedContext))

  const reqCtx = raw[REQUEST_CONTEXT] as RequestContext | undefined
  if (!reqCtx) {
    return {
      abort() {},
      async close() {},
      onClose() {},
      signal: new AbortController().signal,
      ...providedContext,
    }
  }

  let signal: AbortSignal | undefined
  return {
    abort: (value?: unknown) => reqCtx.abort(value),
    close: () => reqCtx.close(),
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
  /** End this call with an Abort on the page, see https://telefunc.com/getContext */
  abort: (value?: unknown) => void
  /** Gracefully close everything this call returned to the page, see https://telefunc.com/getContext */
  close: () => Promise<void>
  /** Register a callback that fires when the request lifecycle ends for any reason
   *  (response sent, stream complete, or client disconnect). Fires exactly once. */
  onClose: (cb: () => void) => void
  /** AbortSignal that fires when the request lifecycle ends. Same timing as onClose. */
  signal: AbortSignal
}

function provideTelefuncContext<Context extends object, Result>(context: Context, fn: () => Result): Result {
  assertUsage(isObject(context), '[provideTelefuncContext(context, fn)] Argument `context` should be an object')
  assertUsage(
    arguments.length >= 2,
    '[provideTelefuncContext(context, fn)] Argument `fn` missing, see https://telefunc.com/migration/provideTelefuncContext',
  )
  assertUsage(isCallable(fn), '[provideTelefuncContext(context, fn)] Argument `fn` should be a function')
  return restoreContext(composeContext(context), fn)
}

/** A new scope keeps the keys of the current one: `provided` adds to its
 *  provided context and overrides its keys. A withheld context stays with
 *  the callback that withholds it. */
function composeContext(provided: object | null | undefined): Context {
  const { [WITHHELD_CONTEXT]: _withheld, ...context }: Context = getRawContext() ?? {}
  if (provided) {
    const parentProvided = context[PROVIDED_CONTEXT] as object | undefined
    context[PROVIDED_CONTEXT] = parentProvided ? mergeProperties(parentProvided, provided) : provided
  }
  return context
}

/** Runs `fn(...args)` where `getContext()` throws: a server-side callback that delivers
 *  other users' messages gets no user's context, whoever's code delivered the message. An adapter's
 *  scope stays: on Cloudflare, the session a publish or subscribe goes through. */
function withoutContext<Args extends unknown[], R>(fn: (...args: Args) => R, ...args: Args): R {
  const raw = getRawContext()
  // Nothing to withhold: outside any context, or in a withheld one
  if (!raw || raw[WITHHELD_CONTEXT]) return fn(...args)
  const { [PROVIDED_CONTEXT]: _provided, [REQUEST_CONTEXT]: _request, ...adapterScope } = raw
  return restoreContext({ ...adapterScope, [WITHHELD_CONTEXT]: true }, () => fn(...args))
}

// Keeps getters, which `getContext()` reads on each call.
function mergeProperties(target: object, source: object): object {
  return Object.defineProperties(
    {},
    { ...Object.getOwnPropertyDescriptors(target), ...Object.getOwnPropertyDescriptors(source) },
  )
}
