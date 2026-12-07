export { getRawContext }
export { getScopedContext }
export { restoreContext }
export { runProvidedContext }
export { provideContext }
export { registerAsyncStorage }
export { installAsyncMode }
export { isAsyncMode }
export { composeContext }
export { PROVIDED_CONTEXT }
export type { Context }

import { getGlobalObject } from '../../../utils/getGlobalObject.js'
import { assert, assertUsage } from '../../../utils/assert.js'
import { restoreContext_sync, getContext_sync } from './sync.js'
import { REQUEST_CONTEXT } from './requestContext.js'
import type { RequestContext } from './requestContext.js'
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
const PROVIDED_CONTEXT: unique symbol = Symbol.for('telefunc.providedContext')
const FUNCTIONS_PINNED: unique symbol = Symbol.for('telefunc.contextFunctionsPinned')

// Every Telefunc copy in the process reads and restores context through the functions on this shared object.
const globalObject = getGlobalObject<{
  getContext: () => Context | null
  restoreContext: <T>(context: Context | null, fn: () => T) => T
  provideTelefuncContext: ProvideContext | null
  isAsyncMode: boolean
  asyncStorageCtor: StorageConstructor | null
  asyncStore: AsyncLocalStorage<Binding> | null
  /** The context reader of a published copy's `telefunc/async_hooks` that loaded first: its calls may still be running. */
  legacyGetContext?: () => Context | null
  [FUNCTIONS_PINNED]?: true
}>('context.ts', {
  getContext: readCurrentContext,
  restoreContext: restoreInStorage,
  provideTelefuncContext: null,
  isAsyncMode: false,
  asyncStorageCtor: null,
  asyncStore: null,
})
// The first copy pins these functions, so a published `telefunc/async_hooks` can't swap in its own separate `AsyncLocalStorage`.
if (!globalObject[FUNCTIONS_PINNED]) {
  if (globalObject.isAsyncMode) globalObject.legacyGetContext = globalObject.getContext
  Object.defineProperties(globalObject, {
    [FUNCTIONS_PINNED]: { value: true, configurable: true },
    getContext: pinned(() => readCurrentContext),
    restoreContext: pinned(() => restoreInStorage),
    provideTelefuncContext: pinned(() => (globalObject.isAsyncMode ? enterProvidedContext : null)),
  })
}

function pinned(get: () => unknown): PropertyDescriptor {
  return { get, set() {}, enumerable: true, configurable: true }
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

/** `provideTelefuncContext(context)` of `telefunc/async_hooks`: the rest of the current call runs with `provided` added to its context. */
function enterProvidedContext(provided: object): void {
  const store = activateAsyncStorage()
  assert(store)
  const unsupported =
    '[provideTelefuncContext()] This runtime does not support AsyncLocalStorage.enterWith(). Pass context directly to serve() instead.'
  assertUsage(typeof store.enterWith === 'function', unsupported)
  const scoped = getScopedContext()
  try {
    store.enterWith({ current: composeContext(scoped, provided), scoped })
  } catch (err) {
    // Cloudflare Workers have `enterWith()` but it throws.
    assertUsage(!(err instanceof Error && NOT_IMPLEMENTED.test(err.message)), unsupported)
    throw err
  }
}

function readCurrentContext(): Context | null {
  const binding = globalObject.asyncStore?.getStore()
  if (binding !== undefined) return binding.current
  return getContext_sync() ?? globalObject.legacyGetContext?.() ?? null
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
function installAsyncMode(ctor: StorageConstructor): void {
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

// ── Composition ────────────────────────────────────────────────────

/** A new scope keeps every key of `parent`: its provided fields are merged with `provided`, and `request` replaces its request. */
function composeContext(parent: Context | null, provided?: object | null, request?: RequestContext): Context {
  const next: Context = parent ? Object.defineProperties({}, Object.getOwnPropertyDescriptors(parent)) : {}
  if (provided != null) {
    const outerProvided = parent?.[PROVIDED_CONTEXT] as object | undefined
    next[PROVIDED_CONTEXT] = outerProvided ? { ...outerProvided, ...provided } : provided
  }
  if (request !== undefined) next[REQUEST_CONTEXT] = request
  return next
}
