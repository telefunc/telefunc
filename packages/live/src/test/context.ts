export { runWithContext }

import 'telefunc/async_hooks'
import type { AsyncLocalStorage } from 'node:async_hooks'

/** Runs `fn` inside Telefunc's async context store, as a telefunction request does. */
function runWithContext<T>(context: object, fn: () => T): T {
  const store: AsyncLocalStorage<object> = (globalThis as any)._telefunc['getContext/async.ts'].asyncStore
  return store.run(context, fn)
}
