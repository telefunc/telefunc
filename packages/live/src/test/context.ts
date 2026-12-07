export { runWithContext }

import { AsyncLocalStorage } from 'node:async_hooks'

/** Runs `fn` inside Telefunc's async context store, as a telefunction request does. */
function runWithContext<T>(context: object, fn: () => T): T {
  const store: AsyncLocalStorage<{ current: object; scoped: object }> = ((globalThis as any)._telefunc[
    'context.ts'
  ].asyncStore ??= new AsyncLocalStorage())
  return store.run({ current: context, scoped: context }, fn)
}
