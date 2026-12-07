export { getRawContext }
export { getScopedContext }
export { restoreContext }
export { runProvidedContext }
export { enterProvidedContext }
export { provideContext }
export { registerAsyncStorage }
export { installAsyncMode }
export { isAsyncMode }
export type { Context }

import { getGlobalObject } from '../../../utils/getGlobalObject.js'
import { assert, assertUsage } from '../../../utils/assert.js'
import { restoreContext_sync, getContext_sync } from './sync.js'
import type { AsyncLocalStorage } from 'node:async_hooks'

/** Unified context object. Symbol-keyed — each concern owns its own key. */
type Context = {
  [key: symbol]: unknown
}

// ── Storage ────────────────────────────────────────────────────────

/** `current` is what `getRawContext()` returns; `scoped` is what a new scope (a provider, an HTTP request) starts from. */
type Binding = { current: Context | null; scoped: Context | null }
type StorageConstructor = typeof AsyncLocalStorage
type ProvideContext = (context: object) => void

const NOT_IMPLEMENTED = /not implemented/i

// Every Telefunc copy in the process reads and restores context through the functions on this shared object.
const globalObject = getGlobalObject<{
  getContext: () => Context | null
  restoreContext: <T>(context: Context | null, fn: () => T) => T
  provideTelefuncContext: ProvideContext | null
  isAsyncMode: boolean
  asyncStorageCtor: StorageConstructor | null
  asyncStore: AsyncLocalStorage<Binding> | null
}>('context.ts', {
  getContext: readCurrentContext,
  restoreContext: restoreInStorage,
  provideTelefuncContext: null,
  isAsyncMode: false,
  asyncStorageCtor: null,
  asyncStore: null,
})
// Another Telefunc copy may have created it with functions that miss contexts kept in `AsyncLocalStorage`.
if (!globalObject.isAsyncMode) {
  globalObject.getContext = readCurrentContext
  globalObject.restoreContext = restoreInStorage
}

// ── Public accessors ───────────────────────────────────────────────

/** Get the unified context object. Extensions use this to read/write their own symbol keys. */
function getRawContext(): Context | null {
  return globalObject.getContext()
}

function getScopedContext(): Context | null {
  const binding = globalObject.asyncStore?.getStore()
  if (binding !== undefined) return binding.scoped
  return globalObject.getContext()
}

/** Run `fn` with exactly `context`: `null` hides the caller's context. */
function restoreContext<T>(context: Context | null, fn: () => T): T {
  return globalObject.restoreContext(context, fn)
}

/** `provideTelefuncContext(context, fn)`: the context then also reaches code that runs after an `await`, where the runtime has `AsyncLocalStorage`. */
function runProvidedContext<T>(context: Context, fn: () => T): T {
  activateAsyncStorage()
  return restoreContext(context, fn)
}

/** `provideTelefuncContext(context)` of `telefunc/async_hooks`. */
function provideContext(context: object): void {
  assert(globalObject.provideTelefuncContext)
  globalObject.provideTelefuncContext(context)
}

function enterProvidedContext(context: Context): void {
  const store = activateAsyncStorage()
  assert(store)
  const unsupported =
    '[provideTelefuncContext()] This runtime does not support AsyncLocalStorage.enterWith(). Pass context directly to serve() instead.'
  assertUsage(typeof store.enterWith === 'function', unsupported)
  try {
    store.enterWith({ current: context, scoped: getScopedContext() })
  } catch (err) {
    // Cloudflare Workers have `enterWith()` but it throws.
    assertUsage(!(err instanceof Error && NOT_IMPLEMENTED.test(err.message)), unsupported)
    throw err
  }
}

function readCurrentContext(): Context | null {
  const binding = globalObject.asyncStore?.getStore()
  if (binding !== undefined) return binding.current
  return getContext_sync()
}

function restoreInStorage<T>(context: Context | null, fn: () => T): T {
  const store = globalObject.isAsyncMode ? activateAsyncStorage() : globalObject.asyncStore
  if (store) return store.run({ current: context, scoped: context }, fn)
  return restoreContext_sync(context, fn)
}

// ── AsyncLocalStorage ──────────────────────────────────────────────

/** A server adapter hands over the runtime's `AsyncLocalStorage`; nothing uses it until `provideTelefuncContext(context, fn)` is first called. */
function registerAsyncStorage(ctor: StorageConstructor): void {
  globalObject.asyncStorageCtor ??= ctor
}

/** `telefunc/async_hooks`: every context is kept in `AsyncLocalStorage`. */
function installAsyncMode(ctor: StorageConstructor, provideTelefuncContext: ProvideContext): void {
  globalObject.getContext = readCurrentContext
  globalObject.restoreContext = restoreInStorage
  globalObject.provideTelefuncContext = provideTelefuncContext
  globalObject.isAsyncMode = true
  registerAsyncStorage(ctor)
}

function isAsyncMode(): boolean {
  return globalObject.isAsyncMode
}

function getAsyncStorageCtor(): StorageConstructor | null {
  globalObject.asyncStorageCtor ??=
    (
      globalThis as {
        process?: {
          getBuiltinModule?: (id: string) => { AsyncLocalStorage?: StorageConstructor } | undefined
        }
      }
    ).process?.getBuiltinModule?.('node:async_hooks')?.AsyncLocalStorage ?? null
  return globalObject.asyncStorageCtor
}

// On Node.js 22 the first `run()` turns on an async hook for the whole process, so the store is created on first use.
function activateAsyncStorage(): AsyncLocalStorage<Binding> | null {
  if (globalObject.asyncStore) return globalObject.asyncStore
  const ctor = getAsyncStorageCtor()
  if (!ctor) return null
  globalObject.asyncStore = new ctor<Binding>()
  return globalObject.asyncStore
}
