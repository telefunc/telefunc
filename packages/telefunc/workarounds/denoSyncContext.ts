// TODO: remove once Deno ships https://github.com/denoland/deno/pull/37204 (https://github.com/denoland/deno/issues/37184).
// On Deno, the context of a dynamic `import()` leaks into later requests, so Telefunc doesn't use AsyncLocalStorage there.
export { isDenoAsyncHooksDisabled }
export { getContext_sync }
export { restoreContext_sync }

import type { Context } from '../node/server/context/context.js'
import { getGlobalObject } from '../utils/getGlobalObject.js'
import { hasProp } from '../utils/hasProp.js'

const syncState = getGlobalObject<{ context: Context | null }>('workarounds/denoSyncContext.ts', {
  context: null,
})

function isDenoAsyncHooksDisabled(): boolean {
  return hasProp(globalThis, 'Deno', 'object')
}

function getContext_sync(): Context | null {
  return syncState.context
}

// We provide `context` only while `fn()` runs synchronously
// - The code that runs afterwards may belong to another HTTP request => using a queue (e.g. `process.nextTick()`) means potentially leaking `context` to another HTTP request and is a security issue, see https://github.com/telefunc/telefunc/pull/520#issuecomment-7134162671
function restoreContext_sync<T>(context: Context | null, fn: () => T): T {
  const previous = syncState.context
  syncState.context = context
  try {
    return fn()
  } finally {
    // We restore the previous value because calls can be nested: a `getContext().onClose()` callback runs inside the telefunction when the request is already aborted
    syncState.context = previous
  }
}
