// TODO: remove once Deno ships https://github.com/denoland/deno/pull/37204 (https://github.com/denoland/deno/issues/37184).
// On Deno, the context of a dynamic `import()` leaks into later requests, so Telefunc doesn't use AsyncLocalStorage there.
export { createDenoSyncStore }
export type { ContextStore }

import type { Context } from '../node/server/context/context.js'
import { assertUsage } from '../utils/assert.js'
import { hasProp } from '../utils/hasProp.js'

type ContextStore = {
  getStore(): Context | null | undefined
  run<T>(context: Context | null, fn: () => T): T
  enterWith(context: Context): void
}

function createDenoSyncStore(): ContextStore | null {
  if (!hasProp(globalThis, 'Deno', 'object')) return null
  const syncState: { context: Context | null } = { context: null }
  return {
    getStore() {
      return syncState.context
    },
    // We provide `context` only while `fn()` runs synchronously
    // - The code that runs afterwards may belong to another HTTP request => using a queue (e.g. `process.nextTick()`) means potentially leaking `context` to another HTTP request and is a security issue, see https://github.com/telefunc/telefunc/pull/520#issuecomment-7134162671
    run<T>(context: Context | null, fn: () => T): T {
      const previous = syncState.context
      syncState.context = context
      try {
        return fn()
      } finally {
        // We restore the previous value because nested scopes and direct calls run synchronously inside an outer context.
        syncState.context = previous
      }
    },
    enterWith() {
      assertUsage(
        false,
        "[provideTelefuncContext(context, fn)] Argument `fn` missing: Telefunc doesn't use AsyncLocalStorage on Deno (https://github.com/denoland/deno/issues/37184), see https://telefunc.com/migration/provideTelefuncContext",
      )
    },
  }
}
