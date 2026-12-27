export { watcherOf }

import type { Query, QueryCacheNotifyEvent, QueryClient } from '@tanstack/query-core'
import type { Live } from '../../live/live.js'
import { REFETCH_WINDOW } from '../../live/refetcher.js'
import { processWide } from '../../util/processWide.js'
import { isRejected, isStored, ONLY_PAGE, refetch, storedPages, type Page } from './queries.js'

/** The old `Live`s stay open until the cache accepts their replacements, even across fetch retries. */
type Slot = {
  owner: Owner | undefined
  candidate: Candidate | undefined
  fetch: Fetch | undefined
  lastFetchStart: number
  timer: ReturnType<typeof setTimeout> | undefined
}
/** The `Live` of each page: holding one keeps the server listening to its rows. */
type Lives = Map<Page, Live<unknown>>
/** What keeps the query's data up to date. */
type Owner = {
  lives: Lives
  /** The pages to fetch again: their `Live` went stale, or they have none. */
  changed: Set<Page>
  /** Whether that started a refetch. */
  dispatched: boolean
  /** The error one of them closed with. */
  error: Error | undefined
  /** Aborting it removes the query's callbacks from them. */
  listening: AbortController
}
/** What a running fetch, whose signal is `signal`, got so far. */
type Candidate = { lives: Lives; signal: AbortSignal }
type Fetch = { signal: AbortSignal; stop: () => void }
/** A running fetch of a query, one page at a time. */
type Fetching = {
  offer(page: Page, live: Live<unknown>): void
  /** The `Live` of `page` when it needs no fetch: another page's change started the refetch. */
  unchanged(page: Page): Live<unknown> | undefined
}
/** What the fetches of one `QueryClient` hand their `Live`s to, whichever copy of this package made it. Kept per
 *  client, not per `watch()` call: `queryFn: watch(onGetTodos)` makes a new function on each render. */
type Watcher = { start(query: Query, signal: AbortSignal): Fetching }
const watchers = processWide('tanstackWatchers', () => new WeakMap<QueryClient, Watcher>())

function watcherOf(client: QueryClient): Watcher {
  let watcher = watchers.get(client)
  if (watcher) return watcher
  const slots = new Map<Query, Slot>()
  client.getQueryCache().subscribe((event) => {
    const { query } = event
    const slot = slots.get(query)
    if (slot) onCacheEvent(event, slot)
  })
  watcher = { start }
  watchers.set(client, watcher)
  return watcher

  /** Tracks a running fetch of `query` across its pages and retry attempts until it stores, fails terminally, or is
   *  cancelled. */
  function start(query: Query, signal: AbortSignal): Fetching {
    const slot = slotOf(query)
    clearTimer(slot)
    slot.lastFetchStart = performance.now()
    watchFetch(query, slot, signal)
    const offer = (page: Page, live: Live<unknown>) => {
      if (slot.candidate?.signal !== signal) {
        releaseCandidate(slot)
        slot.candidate = { lives: new Map(), signal }
      }
      const { lives } = slot.candidate
      const before = lives.get(page)
      lives.set(page, live)
      if (before && before !== live) void before.close()
    }
    const unchanged = (page: Page) => {
      const { owner } = slot
      if (!owner?.dispatched || owner.changed.has(page)) return undefined
      const live = owner.lives.get(page)
      if (live) offer(page, live)
      return live
    }
    return { offer, unchanged }
  }

  function slotOf(query: Query): Slot {
    let slot = slots.get(query)
    if (!slot) {
      slot = { owner: undefined, candidate: undefined, fetch: undefined, lastFetchStart: 0, timer: undefined }
      slots.set(query, slot)
    }
    return slot
  }

  /** Listens to `signal`, of `query`'s running fetch, until that fetch ends: TanStack Query reuses one `AbortSignal`
   *  across a fetch's pages and retries. */
  function watchFetch(query: Query, slot: Slot, signal: AbortSignal): void {
    if (slot.fetch?.signal === signal) return
    stopFetch(slot)
    const onAbort = () => {
      slot.fetch = undefined
      releaseCandidate(slot)
      releaseIfSpent(query, slot)
      // No `Live` keeps the data up to date: the next mount fetches it again.
      if (!isOpen(slot.owner)) query.invalidate()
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
      // A retry goes on after the pages it got.
      if (event.action.type === 'error' || slot.candidate?.lives.has(ONLY_PAGE)) releaseCandidate(slot)
      // Terminal failure (not a retry's `failed`, and no new fetch started): stop watching the ended fetch's signal.
      if (event.action.type === 'error' && query.state.fetchStatus === 'idle') {
        stopFetch(slot)
        // The refetch its owner going stale started failed, or its owner closed: no `Live` keeps the data up to date.
        if (slot.owner?.dispatched || !isOpen(slot.owner)) releaseOwner(slot)
      }
    }
    // Not our own `invalidate()`, which precedes the refetch.
    if (event.action.type !== 'invalidate') releaseIfSpent(query, slot)
    flush(query, slot)
    forgetIfEmpty(query, slot)
  }
  /** The fetch stored `candidate`'s pages: with the owner's others that the query still holds, they take over. */
  function accept(query: Query, slot: Slot, candidate: Candidate): void {
    const { owner } = slot
    const next: Owner = {
      lives: new Map(),
      changed: new Set(),
      dispatched: false,
      error: undefined,
      listening: new AbortController(),
    }
    for (const page of storedPages(query, candidate.lives)) {
      const live = candidate.lives.get(page) ?? owner?.lives.get(page)
      if (live) next.lives.set(page, live)
      else next.changed.add(page)
    }
    if (slot.fetch?.signal === candidate.signal) stopFetch(slot)
    slot.candidate = undefined
    slot.owner = next
    if (owner) release(owner, next.lives)
    closeUnkept(candidate.lives, next.lives)
    for (const [page, live] of next.lives) listen(query, slot, next, page, live)
    flush(query, slot)
  }

  function listen(query: Query, slot: Slot, owner: Owner, page: Page, live: Live<unknown>): void {
    const { signal } = owner.listening
    live.onStale(
      () => {
        owner.changed.add(page)
        flush(query, slot)
      },
      { signal },
    )
    live.onClose(
      (err) => {
        if (!err) return
        owner.error = err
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
    if (owner.dispatched || owner.changed.size === 0) return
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
    owner.dispatched = true
    // The owner stays open until the refetch is stored, so that the server keeps listening to its rows meanwhile.
    query.invalidate()
    void refetch(query)
  }

  /** The refetch its owner going stale started ended with no `Live` to take over: cancelled, or answered without calling
   *  the telefunction (a persister's cache). The query stays invalidated for its next fetch, which makes it live again. */
  function releaseIfSpent(query: Query, slot: Slot): void {
    if (query.state.fetchStatus !== 'idle' || slot.candidate || !slot.owner?.dispatched) return
    clearTimer(slot)
    releaseOwner(slot)
    query.invalidate()
  }

  function forgetIfEmpty(query: Query, slot: Slot): void {
    if (!slot.owner && !slot.candidate && !slot.fetch && !slot.timer) slots.delete(query)
  }
}

/** Whether every `Live` of `owner` still says when its page changes. */
function isOpen(owner: Owner | undefined): boolean {
  return owner !== undefined && [...owner.lives.values()].every((live) => !live.isClosed)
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
  const { owner, candidate } = slot
  slot.owner = undefined
  if (owner) release(owner, candidate?.lives)
}

function releaseCandidate(slot: Slot): void {
  const { owner, candidate } = slot
  slot.candidate = undefined
  if (candidate) closeUnkept(candidate.lives, owner?.lives)
}

function release(owner: Owner, kept: Lives | undefined): void {
  owner.listening.abort()
  closeUnkept(owner.lives, kept)
}

function closeUnkept(lives: Lives, kept: Lives | undefined): void {
  for (const [page, live] of lives) if (kept?.get(page) !== live) void live.close()
}
