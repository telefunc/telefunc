export { watch }
export type { WatchFn }

// The `Live`s `watch()` takes arrive through the client half of the wire, which an app without Telefunc's bundler
// plugin (`createClient()`) doesn't register otherwise.
import '../../wire/client.js'
import type { QueryFunctionContext, QueryKey } from '@tanstack/query-core'
import { isObject } from 'telefunc/__internal'
import { withContext } from 'telefunc/client'
import { firstAnswer } from '../../live/firstAnswer.js'
import type { Live } from '../../live/live.js'
import { assertUsage } from '../../util/assert.js'
import { isStatic, isWatched, pageOf, queryOf, refetchAfterHydration, WATCH_FN, type WatchFn } from './queries.js'
import { watcherOf, type Watcher } from './watcher.js'

/**
 * Makes a TanStack Query `queryFn` of a telefunction returning a `Live`: TanStack Query fetches the query again each
 * time the value changes on the server, while an observer shows it.
 *
 * ```ts
 * const { data: todos } = useQuery({ queryKey: ['todos', userId], queryFn: watch(onLoad) })
 * ```
 *
 * In an infinite query, the telefunction gets the page parameter last, and only the pages that changed are fetched
 * again:
 *
 * ```ts
 * useInfiniteQuery({
 *   queryKey: ['todos', userId],
 *   queryFn: watch(onLoadPage), // onLoadPage(pageParam)
 *   initialPageParam: 0,
 *   getNextPageParam,
 * })
 * ```
 *
 * It throws on a query with `staleTime: 'static'`, which TanStack Query never refetches. A query fetched without it
 * and read later by an observer with it doesn't throw, and doesn't go live.
 */
function watch<T, TArgs extends unknown[]>(
  telefunction: (...args: TArgs) => Promise<Live<T>>,
  ...args: TArgs
): WatchFn<T>
function watch<T, TArgs extends unknown[], TPageParam>(
  telefunction: (...args: [...TArgs, TPageParam]) => Promise<Live<T>>,
  ...args: TArgs
): WatchFn<T, TPageParam>
function watch<T>(telefunction: (...args: any[]) => Promise<Live<T>>, ...args: unknown[]): WatchFn<T, any> {
  assertUsage(
    typeof telefunction === 'function',
    'watch() takes a telefunction and its arguments, e.g. watch(onGetTodos, userId).',
  )
  const queryFn = async (context: QueryFunctionContext<QueryKey, any>): Promise<T> => {
    const query = queryOf(context.client, context.queryKey, queryFn)
    assertUsage(
      !isStatic(query),
      "watch() can't keep a query with `staleTime: 'static'` up to date: TanStack Query never refetches it. Give the query a `staleTime` in milliseconds, e.g. `staleTime: Infinity`.",
    )
    const isBrowser = typeof window !== 'undefined'
    let watcher: Watcher | undefined
    if (isBrowser) watcher = watcherOf(context.client)
    // TanStack Query refetches the query with its own `queryFn`, which must be a `watch()`.
    assertUsage(
      !query || isWatched(query),
      "Pass `watch()` directly as `queryFn`, e.g. `queryFn: watch(onGetTodos, userId)`, not inside another `queryFn`. To transform the data, use TanStack Query's `select` option. See https://telefunc.com/live#tanstack-query",
    )
    // A persister may call the queryFn of a fetch cancelled since.
    context.signal.throwIfAborted()
    const fetching = query && watcher?.start(query, context.signal)
    const { page, param } = pageOf(context)
    const unchanged = fetching?.unchanged(page) as Live<T> | undefined
    if (unchanged) return unchanged.data
    // Lets an aborted fetch cancel the telefunction's request.
    const call = (signal: AbortSignal) => withContext(telefunction, { signal })(...args, ...param)
    const value = await firstAnswer(call, { live: fetching?.replaced(page), signal: context.signal })
    assertUsage(
      isObject(value) && typeof value.onStale === 'function',
      'watch() takes a telefunction returning a `Live`, e.g. a query ending with `.live()`.',
    )
    if (!isBrowser) {
      // The telefunction ran here, on the server (SSR): the value reaches the browser with the HTML, not live.
      if (query && !context.signal.aborted) refetchAfterHydration(context.client, query)
      context.signal.throwIfAborted()
      return value.data
    }
    // Cancelled, or out of the cache, while the telefunction ran: no fetch will store it.
    if (!fetching || context.signal.aborted) void value.close()
    else fetching.offer(page, value)
    context.signal.throwIfAborted()
    return value.data
  }
  // A re-render passes a new `watch()` function as the query's `queryFn` while the previous one may still run.
  return Object.assign(queryFn, { [WATCH_FN]: true } as const)
}
