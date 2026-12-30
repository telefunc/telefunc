export {
  addsPage,
  isRejected,
  isSetByApp,
  isStatic,
  isStored,
  isWatched,
  ONLY_PAGE,
  pageOf,
  queryOf,
  refetch,
  refetchAfterHydration,
  storedPages,
  WATCH_FN,
}
export type { Page, WatchFn }

// What the package knows of TanStack Query, from 5.66 on: none of it gives a `queryFn` its `Query` or tells which fetch
// an event is about.

import type {
  Query,
  QueryCacheNotifyEvent,
  QueryClient,
  QueryFunctionContext,
  QueryKey,
  QueryObserverOptions,
} from '@tanstack/query-core'
import { isObject } from 'telefunc/__internal'
import { assertUsage } from '../../util/assert.js'
import { keyOfValues } from '../../util/keyOfValues.js'

/** A `queryFn` `watch()` made, called with a `pageParam` in an infinite query. TypeScript infers an inline call that
 *  returns a bare function last: `select` and `getNextPageParam` would then get an `unknown`. */
type WatchFn<T, TPageParam = never> = ((context: QueryFunctionContext<QueryKey, TPageParam>) => Promise<T>) & {
  readonly [WATCH_FN]: true
}

/** A page of an infinite query: its page parameter, comparable. */
type Page = unknown
/** The one page of any other query, for whichever copy of this package fetches it. */
const ONLY_PAGE = Symbol.for('@telefunc/live/onlyPage')

/** Marks the `queryFn`s `watch()` makes, whichever copy of this package made them. */
const WATCH_FN: unique symbol = Symbol.for('@telefunc/live/watchQueryFn')

function isWatchFn(fn: unknown): boolean {
  return typeof fn === 'function' && Object.hasOwn(fn, WATCH_FN)
}

/** Whether `query` or an observer of it was given a `watch()` function, not one that calls it. A component that only
 *  reads the cache leaves the query without a function (`skipToken`, or no `queryFn`). */
function isWatched(query: Query): boolean {
  const { queryFn } = query.options
  if (typeof queryFn !== 'function' || isWatchFn(queryFn)) return true
  return query.observers.some(({ options }) => isWatchFn(options.queryFn))
}

/** The options of an enabled observer of `query` whose `queryFn` is a `watch()` function. */
function watchedObserverOptions(query: Query): QueryObserverOptions | undefined {
  for (const { options } of query.observers) if (isWatchFn(options.queryFn) && isEnabled(options, query)) return options
  return undefined
}

function isEnabled({ enabled }: QueryObserverOptions, query: Query): boolean {
  if (typeof enabled === 'function') return enabled(query) !== false
  return enabled !== false
}

/** Fetches `query` again as its observers would: `cancelRefetch: false` joins a fetch that started meanwhile. */
async function refetch(query: Query): Promise<void> {
  let options: QueryObserverOptions | undefined
  if (!isWatchFn(query.options.queryFn)) options = watchedObserverOptions(query)
  try {
    await query.fetch(options, { cancelRefetch: false })
  } catch {
    // The query holds the error.
  }
}

/** A fetch stored its data. `setQueryData()` is `manual`. */
function isStored(event: QueryCacheNotifyEvent & { type: 'updated' }): boolean {
  return event.action.type === 'success' && !event.action.manual
}

/** The app called `setQueryData()`. */
function isSetByApp(event: QueryCacheNotifyEvent & { type: 'updated' }): boolean {
  return event.action.type === 'success' && event.action.manual === true
}

/** Whether the last fetch of `query` was an infinite query's `fetchNextPage()` or `fetchPreviousPage()`. */
function addsPage(query: Query): boolean {
  return query.state.fetchMeta?.fetchMore !== undefined
}

/** A fetch's attempt failed, or the fetch did. Up to 5.85.1, a cancelled fetch also ends with an `error`, which
 *  reverts the query's state instead of setting its error. */
function isRejected(event: QueryCacheNotifyEvent & { type: 'updated' }): boolean {
  const { action } = event
  if (action.type === 'failed') return true
  if (action.type !== 'error') return false
  return !(isObject(action.error) && action.error.revert === true && event.query.state.error !== action.error)
}

/** Marks a query fetched on the server stale once its value is in: the browser then fetches it again on mount, whatever
 *  its `staleTime` in milliseconds, and that fetch makes it live. TanStack's dehydrated state carries the mark. */
function refetchAfterHydration(client: QueryClient, query: Query): void {
  const stop = client.getQueryCache().subscribe((event) => {
    if (event.query !== query) return
    if (event.type === 'removed') return stop()
    if (event.type !== 'updated') return
    if (isStored(event)) {
      stop()
      // Streamed hydration may have sent the value already: the browser takes a later state of it only when its
      // `dataUpdatedAt` is newer.
      query.setState({ ...query.state, isInvalidated: true, dataUpdatedAt: query.state.dataUpdatedAt + 1 })
    } else if (query.state.fetchStatus === 'idle') stop()
  })
}

/** Whether TanStack Query never refetches `query`: `staleTime: 'static'` on it (`fetchQuery()`, `prefetchQuery()`, the
 *  client's defaults) or on one of its observers. Before 5.79, TanStack Query has no `'static'`. */
function isStatic(query: Query | undefined): boolean {
  if (!query) return false
  const { staleTime } = query.options as { staleTime?: unknown }
  if (query.isStatic?.()) return true
  if (typeof staleTime === 'function') return staleTime(query) === 'static'
  return staleTime === 'static'
}

/** The query a fetch with `queryKey` is for: TanStack passes a query's own key to its `queryFn`, whatever hashes it
 *  (`queryHash`, `queryKeyHashFn`). Queries sharing one key array are told apart by their `queryFn`. `undefined` once
 *  it left the cache. */
function queryOf(client: QueryClient, queryKey: QueryKey, queryFn: unknown): Query | undefined {
  const queries = client
    .getQueryCache()
    .getAll()
    .filter((query) => query.queryKey === queryKey)
  if (queries.length <= 1) return queries[0]
  const own = queries.filter((query) => query.options.queryFn === queryFn)
  assertUsage(
    own.length === 1,
    'watch() needs each query to have its own `queryKey` array: queries with different `queryHash` share one.',
  )
  return own[0]
}

/** The page a `queryFn` was called for, and the argument that asks for it, if any. */
function pageOf(context: QueryFunctionContext<QueryKey, any>): { page: Page; param: [] | [unknown] } {
  // Set for an infinite query only.
  if (!('pageParam' in context)) return { page: ONLY_PAGE, param: [] }
  const { pageParam } = context
  return { page: pageWith(pageParam), param: [pageParam] }
}

function pageWith(pageParam: unknown): Page {
  return keyOfValues([pageParam]) ?? pageParam
}

/** The pages `query` holds once a fetch that got `lives` was stored. */
function storedPages(query: Query, lives: ReadonlyMap<Page, unknown>): Page[] {
  if (lives.has(ONLY_PAGE)) return [ONLY_PAGE]
  const { pageParams } = query.state.data as { pageParams: unknown[] }
  return pageParams.map(pageWith)
}
