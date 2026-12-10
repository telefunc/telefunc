export { getRawContext }
export { restoreContext }
export type { Context }

import { AsyncLocalStorage } from 'node:async_hooks'
import { getGlobalObject } from '../../../utils/getGlobalObject.js'
import { assert } from '../../../utils/assert.js'
import { isObject } from '../../../utils/isObject.js'
import { createDenoSyncStore } from '../../../workarounds/denoSyncContext.js'
import type { ContextStore } from '../../../workarounds/denoSyncContext.js'

/** Unified context object. Symbol-keyed — each concern owns its own key. */
type Context = {
  [key: symbol]: unknown
}

// ── Storage ────────────────────────────────────────────────────────

const globalObject = getGlobalObject<{ asyncStore: ContextStore }>('context/context.ts', {
  asyncStore: createDenoSyncStore() ?? new AsyncLocalStorage<Context | null>(),
})

// ── Public accessors ───────────────────────────────────────────────

/** Get the unified context object. Extensions use this to read/write their own symbol keys. */
function getRawContext(): Context | null {
  return globalObject.asyncStore.getStore() ?? null
}

/** Runs `fn` with `context`: with `null`, with none. */
function restoreContext<T>(context: Context | null, fn: () => T): T {
  assert(context === null || isObject(context))
  if ((globalObject.asyncStore.getStore() ?? null) === context) return fn()
  return globalObject.asyncStore.run(context, fn)
}
