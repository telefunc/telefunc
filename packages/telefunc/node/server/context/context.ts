export { getRawContext }
export { getParentContext }
export { restoreContext }
export { enterContext }
export type { Context }

import { AsyncLocalStorage } from 'node:async_hooks'
import { getGlobalObject } from '../../../utils/getGlobalObject.js'
import { assert, assertUsage } from '../../../utils/assert.js'
import { isObject } from '../../../utils/isObject.js'
import { createDenoSyncStore } from '../../../workarounds/denoSyncContext.js'
import type { ContextStore } from '../../../workarounds/denoSyncContext.js'

/** Unified context object. Symbol-keyed — each concern owns its own key. */
type Context = {
  [key: symbol]: unknown
}

const ENTERED_CONTEXT: unique symbol = Symbol.for('telefunc.enteredContext')

// ── Storage ────────────────────────────────────────────────────────

const globalObject = getGlobalObject<{ asyncStore: ContextStore }>('context/context.ts', {
  asyncStore: createDenoSyncStore() ?? new AsyncLocalStorage<Context | null>(),
})

// ── Public accessors ───────────────────────────────────────────────

/** Get the unified context object. Extensions use this to read/write their own symbol keys. */
function getRawContext(): Context | null {
  return globalObject.asyncStore.getStore() ?? null
}

/** What a new scope builds on: the current context, unless `enterContext()` set it, which can leak on Node 22. */
function getParentContext(): Context | null {
  const context = getRawContext()
  return !context || context[ENTERED_CONTEXT] ? null : context
}

/** Runs `fn` with `context`: with `null`, with none. */
function restoreContext<T>(context: Context | null, fn: () => T): T {
  assert(context === null || isObject(context))
  if ((globalObject.asyncStore.getStore() ?? null) === context) return fn()
  return globalObject.asyncStore.run(context, fn)
}

/** The rest of the current call runs with `context`. */
function enterContext(context: Context): void {
  const { asyncStore } = globalObject
  assertUsage(
    typeof asyncStore.enterWith === 'function',
    '[provideTelefuncContext()] This runtime does not support AsyncLocalStorage.enterWith(). Pass context directly to serve() instead.',
  )
  asyncStore.enterWith({ ...context, [ENTERED_CONTEXT]: true })
}
