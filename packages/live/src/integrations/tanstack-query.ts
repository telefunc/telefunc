export { watch }

// The `Live`s `watch()` takes arrive through the client half of the wire, which an app without Telefunc's bundler
// plugin (`createClient()`) doesn't register otherwise.
import '../wire/client.js'
import type {
  Query,
  QueryClient,
  QueryCacheNotifyEvent,
  QueryFunctionContext,
  QueryKey,
  QueryObserverOptions,
} from '@tanstack/query-core'
import { isObject } from 'telefunc/__internal'
import { withContext } from 'telefunc/client'
import { assertUsage } from '../util/assert.js'
import type { Live } from '../live/live.js'
import { REFETCH_WINDOW } from '../live/refetcher.js'
import { processWide } from '../util/processWide.js'

/** Marks the `queryFn`s `watch()` makes, whichever copy of this package made them. */
const WATCH_FN = Symbol.for('@telefunc/live/watchQueryFn')

/** The old Live stays open until the cache accepts its replacement, even across fetch retries. */
type Slot = {
  owner: Held | undefined
  candidate: Candidate | undefined
  fetch: Fetch | undefined
  lastFetchStart: number
  timer: ReturnType<typeof setTimeout> | undefined
}
/** A `Live` (holding it keeps the server listening to its rows), what removes the query's callbacks from it, whether
 *  it went stale and whether that started a refetch yet, and the error it closed with. */
type Held = {
  value: Live<unknown>
  listening: AbortController
  stale: 'none' | 'pending' | 'dispatched'
  error: Error | undefined
}
type Candidate = Held & { signal: AbortSignal }
type Fetch = { signal: AbortSignal; stop: () => void }
/** What the fetches of one `QueryClient` hand their `Live` to, whichever copy of this package made it. Kept per
 *  client, not per `watch()` call: `queryFn: watch(onGetTodos)` makes a new function on each render. */
type Watcher = {
  start(query: Query, signal: AbortSignal): (value: Live<unknown>) => void
  /** Whether the last fetch of `query` started with a `watch()` function, `undefined` if it did before the watcher. */
  isFetchWatched(query: Query): boolean | undefined
}
const watchers = processWide('tanstackWatchers', () => new WeakMap<QueryClient, Watcher>())

/**
 * Makes a TanStack Query `queryFn` of a telefunction returning a `Live`: TanStack Query fetches the query again each
 * time the value changes on the server, while an observer shows it.
 *
 * ```ts
 * const { data: todos } = useQuery({ queryKey: ['todos', userId], queryFn: watch(onGetTodos, userId) })
 * ```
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
  const queryFn = async (context: QueryFunctionContext): Promise<T> => {
    const query = queryOf(context.client, context.queryKey, queryFn)
    assertUsage(
      !isStatic(query),
      "watch() can't keep a query with `staleTime: 'static'` up to date: TanStack Query never refetches it. Give the query a `staleTime` in milliseconds, e.g. `staleTime: Infinity`.",
    )
    const isBrowser = typeof window !== 'undefined'
    const watcher = isBrowser ? watcherOf(context.client) : undefined
    // TanStack Query refetches the query with its own `queryFn`, which must be this one.
    assertUsage(
      !query || isWatched(query, queryFn, watcher),
      "Pass `watch()` directly as `queryFn`, e.g. `queryFn: watch(onGetTodos, userId)`, not inside another `queryFn`. To transform the data, use TanStack Query's `select` option.",
    )
    // A persister may call the queryFn of a fetch cancelled since.
    context.signal.throwIfAborted()
    const offer = watcher && query ? watcher.start(query, context.signal) : undefined
    // Lets an aborted fetch cancel the telefunction's request.
    const value = await withContext(telefunction, { signal: context.signal })(...args)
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
    if (!offer || context.signal.aborted) void value.close()
    else offer(value)
    context.signal.throwIfAborted()
    return value.data
  }
  // A re-render passes a new `watch()` function as the query's `queryFn` while the previous one may still run.
  Object.defineProperty(queryFn, WATCH_FN, { value: true, configurable: true })
  return queryFn
}

function isWatchFn(fn: unknown): boolean {
  return typeof fn === 'function' && Object.hasOwn(fn, WATCH_FN)
}

/** Whether the fetch of `query` that started last calls `fn` itself, not a function around it. A paused fetch or a retry
 *  calls the query's current `queryFn`, and a persister maybe the one the fetch started with. A fetch that started
 *  before the client's watcher listened called a `watch()` function if the query's `queryFn` is one, or, beside an
 *  enabled observer holding one, if the query has no `queryFn` (`skipToken`), an enabled observer holds `fn`, or a
 *  disabled observer set the options while a persister restored the fetch. */
function isWatched(query: Query, fn: unknown, watcher: Watcher | undefined): boolean {
  if (query.options.queryFn === fn) return true
  const isFetchWatched = watcher?.isFetchWatched(query)
  if (isFetchWatched !== undefined) return isFetchWatched
  if (isWatchFn(query.options.queryFn)) return true
  const watched = watchedObserverOptions(query)
  if (!watched) return false
  if (typeof query.options.queryFn !== 'function') return true
  for (const { options } of query.observers) if (options.queryFn === fn && isEnabled(options, query)) return true
  // TanStack Query keeps the options of the observer that set them last, even once it left.
  return watched.persister !== undefined && !isEnabled(query.options as QueryObserverOptions, query)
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

function watcherOf(client: QueryClient): Watcher {
  let watcher = watchers.get(client)
  if (watcher) return watcher
  const slots = new Map<Query, Slot>()
  const fetchWatched = new WeakMap<Query, boolean>()
  client.getQueryCache().subscribe((event) => {
    const { query } = event
    // A persister may call the `queryFn` the fetch starts with after another observer changed the query's options.
    if (event.type === 'updated' && event.action.type === 'fetch')
      fetchWatched.set(query, isWatchFn(query.options.queryFn))
    const slot = slots.get(query)
    if (slot) onCacheEvent(event, slot)
  })
  watcher = { start, isFetchWatched: (query) => fetchWatched.get(query) }
  watchers.set(client, watcher)
  return watcher

  /** Tracks a running fetch of `query` across its retry attempts until it stores, fails terminally, or is cancelled. */
  function start(query: Query, signal: AbortSignal): (value: Live<unknown>) => void {
    let slot = slots.get(query)
    if (!slot) {
      slot = { owner: undefined, candidate: undefined, fetch: undefined, lastFetchStart: 0, timer: undefined }
      slots.set(query, slot)
    }
    clearTimer(slot)
    slot.lastFetchStart = performance.now()
    watchFetch(query, slot, signal)
    /** Keeps `value` as the candidate of `query`'s running fetch, until that fetch is stored, fails or is cancelled. */
    return (value) => {
      const candidate: Candidate = { value, listening: new AbortController(), stale: 'none', error: undefined, signal }
      listen(query, slot, candidate)
      slot.candidate = candidate
    }
  }

  /** Listens to `signal`, of `query`'s running fetch, until that fetch ends: TanStack Query reuses one `AbortSignal`
   *  across a fetch's retries. */
  function watchFetch(query: Query, slot: Slot, signal: AbortSignal): void {
    if (slot.fetch?.signal === signal) return
    stopFetch(slot)
    const onAbort = () => {
      slot.fetch = undefined
      releaseCandidate(slot)
      releaseIfSpent(query, slot)
      // No `Live` keeps the data up to date: the next mount fetches it again.
      if (!slot.owner || slot.owner.value.isClosed) query.invalidate()
      else flush(query, slot)
      forgetIfEmpty(query, slot)
    }
    signal.addEventListener('abort', onAbort, { once: true })
    slot.fetch = { signal, stop: () => signal.removeEventListener('abort', onAbort) }
  }

  function onCacheEvent(event: QueryCacheNotifyEvent, slot: Slot): void {
    const { query } = event
    if (event.type === 'removed') {
      slots.delete(query)
      clearTimer(slot)
      stopFetch(slot)
      releaseOwner(slot)
      releaseCandidate(slot)
      return
    }
    // Its last observer may have left while a refetch waited.
    if (event.type === 'observerRemoved') return flush(query, slot)
    if (event.type !== 'updated') return
    if (slot.candidate && isStored(event)) return accept(query, slot, slot.candidate)
    if (isRejected(event)) {
      releaseCandidate(slot)
      // Terminal failure (not a retry's `failed`, and no new fetch started): stop watching the ended fetch's signal.
      if (event.action.type === 'error' && query.state.fetchStatus === 'idle') {
        stopFetch(slot)
        // The refetch its owner going stale started failed, or its owner closed: no `Live` keeps the data up to date.
        if (slot.owner?.stale === 'dispatched' || slot.owner?.value.isClosed) releaseOwner(slot)
      }
    }
    // Not our own `invalidate()`, which precedes the refetch.
    if (event.action.type !== 'invalidate') releaseIfSpent(query, slot)
    flush(query, slot)
    forgetIfEmpty(query, slot)
  }

  /** The fetch stored `candidate`'s data: it takes over from the owner. */
  function accept(query: Query, slot: Slot, candidate: Candidate): void {
    slot.candidate = undefined
    if (slot.fetch?.signal === candidate.signal) stopFetch(slot)
    releaseOwner(slot)
    slot.owner = candidate
    // It went stale, or closed, while its fetch was being saved.
    flush(query, slot)
  }

  function listen(query: Query, slot: Slot, held: Held): void {
    const { signal } = held.listening
    held.value.onStale(
      () => {
        held.stale = 'pending'
        flush(query, slot)
      },
      { signal },
    )
    held.value.onClose(
      (err) => {
        if (!err) return
        held.error = err
        flush(query, slot)
      },
      { signal },
    )
  }

  /** Gives the query the error its owner closed with. Once its owner went stale, refetches it while an observer shows
   *  it, else marks it for the next mount to fetch and lets go of the owner. A running fetch, or one whose value isn't
   *  stored yet, replaces the owner: the event ending that fetch flushes again. */
  function flush(query: Query, slot: Slot): void {
    const { owner } = slot
    if (query.state.fetchStatus !== 'idle' || slot.candidate || !owner) return
    if (owner.error) {
      const { error } = owner
      clearTimer(slot)
      releaseOwner(slot)
      query.setState({ ...query.state, status: 'error', error, errorUpdatedAt: Date.now(), isInvalidated: true })
      forgetIfEmpty(query, slot)
      return
    }
    if (owner.stale !== 'pending') return
    if (!query.isActive()) {
      clearTimer(slot)
      releaseOwner(slot)
      query.invalidate()
      forgetIfEmpty(query, slot)
      return
    }
    const wait = slot.lastFetchStart + REFETCH_WINDOW - performance.now()
    if (wait > 0) {
      slot.timer ??= setTimeout(() => {
        slot.timer = undefined
        flush(query, slot)
      }, wait)
      return
    }
    clearTimer(slot)
    // Before `invalidate()`, whose event flushes again.
    owner.stale = 'dispatched'
    // The owner stays open until the refetch is stored, so that the server keeps listening to its rows meanwhile.
    query.invalidate()
    void refetch(query)
  }

  /** The refetch its owner going stale started ended with no `Live` to take over: cancelled, or answered without calling
   *  the telefunction (a persister's cache). The query stays invalidated for its next fetch, which makes it live again. */
  function releaseIfSpent(query: Query, slot: Slot): void {
    if (query.state.fetchStatus !== 'idle' || slot.candidate || slot.owner?.stale !== 'dispatched') return
    clearTimer(slot)
    releaseOwner(slot)
    query.invalidate()
  }

  function forgetIfEmpty(query: Query, slot: Slot): void {
    if (!slot.owner && !slot.candidate && !slot.fetch && !slot.timer) slots.delete(query)
  }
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

function stopFetch(slot: Slot): void {
  slot.fetch?.stop()
  slot.fetch = undefined
}

function clearTimer(slot: Slot): void {
  clearTimeout(slot.timer)
  slot.timer = undefined
}

function releaseOwner(slot: Slot): void {
  const { owner } = slot
  if (!owner) return
  slot.owner = undefined
  release(owner)
}

function releaseCandidate(slot: Slot): void {
  const { candidate } = slot
  if (!candidate) return
  slot.candidate = undefined
  release(candidate)
}

function release(held: Held): void {
  held.listening.abort()
  void held.value.close()
}

// What this file knows of TanStack Query, from 5.66 on: none of it gives a `queryFn` its `Query` or tells which
// fetch an event is about.

/** A fetch stored its data. `setQueryData()` is `manual`. */
function isStored(event: QueryCacheNotifyEvent & { type: 'updated' }): boolean {
  return event.action.type === 'success' && !event.action.manual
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
  return query.isStatic?.() || (typeof staleTime === 'function' ? staleTime(query) : staleTime) === 'static'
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
