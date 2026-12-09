export { getRawContext }
export { getParentContext }
export { restoreContext }
export { enterContext }
export type { Context }

import { AsyncLocalStorage } from 'node:async_hooks'
import { getGlobalObject } from '../../../utils/getGlobalObject.js'
import { assert, assertUsage } from '../../../utils/assert.js'
import { isObject } from '../../../utils/isObject.js'
import { isDenoAsyncHooksDisabled, getContext_sync, restoreContext_sync } from '../../../workarounds/denoSyncContext.js'

/** Unified context object. Symbol-keyed — each concern owns its own key. */
type Context = {
  [key: symbol]: unknown
}

const ENTERED_CONTEXT: unique symbol = Symbol.for('telefunc.enteredContext')

// ── Storage ────────────────────────────────────────────────────────

const globalObject = getGlobalObject('context/context.ts', { asyncStore: new AsyncLocalStorage<Context | null>() })

// ── Public accessors ───────────────────────────────────────────────

/** Get the unified context object. Extensions use this to read/write their own symbol keys. */
function getRawContext(): Context | null {
  return isDenoAsyncHooksDisabled() ? getContext_sync() : (globalObject.asyncStore.getStore() ?? null)
}

/** What a new scope builds on: the current context, unless `enterContext()` set it, which can leak on Node 22. */
function getParentContext(): Context | null {
  const context = getRawContext()
  return !context || context[ENTERED_CONTEXT] ? null : context
}

/** Runs `fn` with `context`: with `null`, with none. */
function restoreContext<T>(context: Context | null, fn: () => T): T {
  assert(context === null || isObject(context))
  if (isDenoAsyncHooksDisabled()) return restoreContext_sync(context, fn)
  if ((globalObject.asyncStore.getStore() ?? null) === context) return fn()
  return globalObject.asyncStore.run(context, fn)
}

/** The rest of the current call runs with `context`. */
function enterContext(context: Context): void {
  assertUsage(
    !isDenoAsyncHooksDisabled(),
    "[provideTelefuncContext(context, fn)] Argument `fn` missing: Telefunc doesn't use AsyncLocalStorage on Deno (https://github.com/denoland/deno/issues/37184), see https://telefunc.com/migration/provideTelefuncContext",
  )
  const { asyncStore } = globalObject
  assertUsage(
    typeof asyncStore.enterWith === 'function',
    '[provideTelefuncContext()] This runtime does not support AsyncLocalStorage.enterWith(). Pass context directly to serve() instead.',
  )
  asyncStore.enterWith({ ...context, [ENTERED_CONTEXT]: true })
}
