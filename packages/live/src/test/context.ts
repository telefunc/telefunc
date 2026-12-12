export { runWithContext }

import type { AsyncLocalStorage } from 'node:async_hooks'
import 'telefunc'

/** Runs `fn` inside Telefunc's async context store, as a telefunction request does. */
function runWithContext<T>(context: object, fn: () => T): T {
  const store: AsyncLocalStorage<object> = (globalThis as any)._telefunc['context/context.ts'].asyncStore
  return store.run(context, fn)
}
