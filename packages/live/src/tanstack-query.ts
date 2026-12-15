export { watch }

import type { Query, QueryClient, QueryFunctionContext, QueryKey } from '@tanstack/query-core'
import { withContext } from 'telefunc/client'
import { assertUsage } from './assert.js'
import type { Live } from './live.js'
import { processWide } from './processWide.js'

/** The live queries of one `QueryClient`, by `queryHash` (the cache's own key: a query's `queryHash`, or what its
 *  `queryKeyHashFn` makes), and how to stop watching its cache. Kept per client, not per `watch()` call: `queryFn:
 *  watch(onGetTodos)` makes a new function on each render. */
type Registry = { queries: Map<string, Watched>; stopWatchingCache: (() => void) | undefined }
/** A query's `Live` (holding it keeps it fetching), and what removes the query's callbacks from it. */
type Watched = { value: Live<unknown>; listening: AbortController }
const registries = processWide('tanstackRegistries', () => new WeakMap<QueryClient, Registry>())

/**
 * Makes a TanStack Query `queryFn` of a telefunction returning a `Live`: the query's data is the value, updated each
 * time the value changes on the server.
 *
 * ```ts
 * const { data: todos } = useQuery({ queryKey: ['todos', userId], queryFn: watch(onGetTodos, userId) })
 * ```
 *
 * It wraps the `queryFn` and imports only `@tanstack/query-core`, no framework adapter. Its end-to-end tests use React.
 *
 * It throws on a query with `staleTime: 'static'`, which TanStack Query never refetches. A query fetched without it
 * and read later by an observer with it doesn't throw, and doesn't go live.
 */
function watch<T, TArgs extends unknown[]>(
  telefunction: (...args: TArgs) => Promise<Live<T>>,
  ...args: TArgs
): (context: QueryFunctionContext) => Promise<T> {
  assertUsage(
    typeof telefunction === 'function',
    'watch() takes a telefunction and its arguments, e.g. watch(onGetTodos, userId).',
  )
  return async (context) => {
    assertUsage(
      !isStatic(queryOf(context.client, context.queryKey)),
      "watch() can't keep a query with `staleTime: 'static'` up to date: TanStack Query never refetches it. Give the query a `staleTime` in milliseconds, e.g. `staleTime: Infinity`.",
    )
    if (context.signal.aborted) throw abortError()
    // Lets an aborted fetch cancel the telefunction's request.
    const value = await withContext(telefunction, { signal: context.signal })(...args)
    if (typeof window === 'undefined') {
      // The telefunction ran here, on the server (SSR): the value reaches the browser with the HTML, not live.
      refetchAfterHydration(context.client, context.queryKey)
      return value.data
    }
    assertUsage(
      typeof value === 'object' && value !== null && typeof value.onChange === 'function',
      'watch() takes a telefunction returning a `Live`, e.g. a query ending with `.live()`.',
    )
    if (context.signal.aborted) {
      void value.close()
      throw abortError()
    }
    const query = queryOf(context.client, context.queryKey)
    // Left the cache while it fetched: no removal will close it.
    if (!query) void value.close()
    else bind(context.client, query, value)
    return value.data
  }
}

/** Sets the query's data each time `value` changes, and its error if `value` ends with one. */
function bind(client: QueryClient, query: Query, value: Live<unknown>): void {
  const registry = registryOf(client)
  const previous = registry.queries.get(query.queryHash)
  if (previous) unwatch(previous)
  const watched: Watched = { value, listening: new AbortController() }
  registry.queries.set(query.queryHash, watched)
  const { signal } = watched.listening
  value.onChange(() => void setData(), { signal })
  value.onClose(
    (err) => {
      if (err && registry.queries.get(query.queryHash) === watched) {
        query.setState({ ...query.state, status: 'error', error: err, fetchStatus: 'idle', errorUpdatedAt: Date.now() })
      }
    },
    { signal },
  )

  async function setData() {
    // A running fetch (its persister saving, its retries) may hold data read before the value changed: wait it out.
    await query.promise?.catch(() => {})
    if (registry.queries.get(query.queryHash) === watched) query.setData(value.data)
  }
}

function unwatch(watched: Watched): void {
  watched.listening.abort()
  void watched.value.close()
}

function registryOf(client: QueryClient): Registry {
  let registry = registries.get(client)
  if (!registry) {
    registry = { queries: new Map(), stopWatchingCache: undefined }
    registries.set(client, registry)
  }
  // A query leaving the cache (garbage-collected, removed) stops being watched; one merely unmounted stays live.
  registry.stopWatchingCache ??= client.getQueryCache().subscribe((event) => {
    if (event.type === 'removed') unbind(registry, event.query.queryHash)
  })
  return registry
}

function unbind(registry: Registry, queryHash: string): void {
  const watched = registry.queries.get(queryHash)
  if (watched) unwatch(watched)
  registry.queries.delete(queryHash)
  if (registry.queries.size > 0) return
  registry.stopWatchingCache?.()
  registry.stopWatchingCache = undefined
}

/** Marks a query fetched on the server stale once its value is in: the browser then fetches it again on mount, whatever
 *  its `staleTime` in milliseconds, and that fetch opens the channel. TanStack's dehydrated state carries the mark. */
function refetchAfterHydration(client: QueryClient, queryKey: QueryKey): void {
  const query = queryOf(client, queryKey)
  if (!query) return
  const stop = client.getQueryCache().subscribe((event) => {
    if (event.query !== query || event.type !== 'updated') return
    if (event.action.type === 'success' || event.action.type === 'error') stop()
    if (event.action.type !== 'success') return
    // Streamed hydration may have sent the value already: the browser takes a later state of it only when its
    // `dataUpdatedAt` is newer.
    query.setState({ ...query.state, isInvalidated: true, dataUpdatedAt: query.state.dataUpdatedAt + 1 })
  })
}

/** Whether TanStack Query never refetches `query`: `staleTime: 'static'` on it (`fetchQuery()`, `prefetchQuery()`, the
 *  client's defaults) or on one of its observers. Before 5.79, TanStack Query has no `'static'`. */
function isStatic(query: Query | undefined): boolean {
  if (!query) return false
  const { staleTime } = query.options as { staleTime?: unknown }
  return query.isStatic?.() || (typeof staleTime === 'function' ? staleTime(query) : staleTime) === 'static'
}

/** The query a fetch with `queryKey` is for: TanStack passes a query's own key to its `queryFn`, whatever hashes it
 *  (`queryHash`, `queryKeyHashFn`). `undefined` once it left the cache. */
function queryOf(client: QueryClient, queryKey: QueryKey): Query | undefined {
  return client
    .getQueryCache()
    .getAll()
    .find((query) => query.queryKey === queryKey)
}

/** The rejection TanStack expects from a cancelled fetch. */
function abortError(): Error {
  const err = new Error('The live query fetch was aborted.')
  err.name = 'AbortError'
  return err
}
