export { WatchedQuery }
export type { Fetching }

import type { Mutation, Query, QueryCacheNotifyEvent, QueryClient } from '@tanstack/query-core'
import { NetworkError } from 'telefunc/client'
import type { Live } from '../../live/live.js'
import { REFETCH_WINDOW, retryDelayAfter } from '../../live/refetcher.js'
import { usageError } from '../../util/assert.js'
import { addsPage, isRejected, isSetByApp, isStored, ONLY_PAGE, refetch, storedPages, type Page } from './queries.js'

/** The `Live` of each page: holding one keeps the server listening to its rows. */
type Lives = Map<Page, Live<unknown>>
/** What keeps the query's data up to date. */
type Owner = {
  lives: Lives
  /** The pages to fetch again: their `Live` went stale, or they have none. */
  changed: Set<Page>
  /** Of them. After one the app `cancelled`, or that couldn't reach the server (`due` again), another one follows. */
  refetch: 'due' | 'dispatched' | 'cancelled'
  /** The error one of them closed with. */
  error: Error | undefined
  /** Aborting it removes the query's callbacks from them. */
  listening: AbortController
}
/** What a running fetch, whose signal is `signal`, got so far. */
type Candidate = { lives: Lives; signal: AbortSignal }
/** The running fetch, and what stops listening to its signal. */
type Fetch = { signal: AbortSignal; stop: () => void }
/** A running fetch of a query, one page at a time. */
type Fetching = {
  offer(page: Page, live: Live<unknown>): void
  /** The `Live` of `page` when it needs no fetch: another page's change started the refetch. */
  unchanged(page: Page): Live<unknown> | undefined
  /** The `Live` of `page` that the one it fetches replaces. */
  replaced(page: Page): Live<unknown> | undefined
}

/** A query `watch()` fetches, as long as it's in the cache: refetched once the `Live`s of its data go stale. They stay
 *  open until the cache accepts their replacements, even across fetch retries. While it's idle, either every page of its
 *  data has a `Live`, or it's invalidated, and its next mount fetches it. */
class WatchedQuery {
  private readonly query: Query
  private readonly client: QueryClient
  private owner: Owner | undefined
  private candidate: Candidate | undefined
  private fetch: Fetch | undefined
  /** The mutations whose optimistic updates the data may hold since one `cancelled` the refetch. */
  private readonly optimistic = new Set<Mutation<any, any, any, any>>()
  /** When the next refetch may start. */
  private nextFetchAt = 0
  /** How long the last refetch waited, while they can't reach the server. */
  private retryDelay: number | undefined
  private timer: ReturnType<typeof setTimeout> | undefined

  constructor(query: Query, client: QueryClient) {
    this.query = query
    this.client = client
  }

  /** Tracks a running fetch across its pages and retry attempts until it stores, fails terminally, or is cancelled. */
  start(signal: AbortSignal): Fetching {
    this.clearTimer()
    this.nextFetchAt = performance.now() + REFETCH_WINDOW
    this.watchFetch(signal)
    return {
      offer: (page, live) => this.offer(signal, page, live),
      unchanged: (page) => {
        if (this.owner?.refetch !== 'dispatched' || this.owner.changed.has(page)) return undefined
        const live = this.owner.lives.get(page)
        if (live) this.offer(signal, page, live)
        return live
      },
      replaced: (page) => this.owner?.lives.get(page),
    }
  }

  private offer(signal: AbortSignal, page: Page, live: Live<unknown>): void {
    if (this.candidate?.signal !== signal) {
      this.releaseCandidate()
      this.candidate = { lives: new Map(), signal }
    }
    const { lives } = this.candidate
    const before = lives.get(page)
    if (before && before !== live && page === ONLY_PAGE) {
      void live.close()
      throw usageError('Call `watch()` once in a `queryFn`: give each live query a `queryKey` of its own.')
    }
    lives.set(page, live)
    if (before && before !== live) void before.close()
  }

  /** Listens to `signal`, of the running fetch, until that fetch ends: TanStack Query reuses one `AbortSignal` across a
   *  fetch's pages and retries. */
  private watchFetch(signal: AbortSignal): void {
    if (this.fetch?.signal === signal) return
    this.stopFetch()
    const onAbort = () => {
      this.fetch = undefined
      this.releaseCandidate()
      this.cancelled()
      this.settle()
    }
    signal.addEventListener('abort', onAbort, { once: true })
    this.fetch = { signal, stop: () => signal.removeEventListener('abort', onAbort) }
  }

  onCacheEvent(event: QueryCacheNotifyEvent): void {
    if (event.type === 'removed') return this.removed()
    if (event.type === 'updated') {
      if (isStored(event)) this.stored()
      else if (isRejected(event)) this.rejected(event.action)
      // A cancelled fetch gives the query the state it had, before its signal aborts.
      else if (this.fetch && this.query.state.fetchStatus === 'idle') this.cancelled()
      else if (isSetByApp(event) && this.owner?.refetch === 'cancelled') this.addOptimisticUpdate()
    }
    // Its last observer may have left while a refetch waited.
    if (event.type === 'updated' || event.type === 'observerRemoved') this.settle()
  }

  private cancelled(): void {
    if (this.owner?.refetch !== 'dispatched') return
    this.owner.refetch = 'cancelled'
    this.addOptimisticUpdate()
  }

  /** The newest running mutation is the one whose `onMutate()` cancelled the refetch or set the data. */
  private addOptimisticUpdate(): void {
    const mutation = this.client.getMutationCache().findAll({ status: 'pending' }).at(-1)
    if (mutation) this.optimistic.add(mutation)
  }

  onMutationEvent(): void {
    if (this.owner?.refetch === 'cancelled') this.settle()
  }

  private removed(): void {
    this.stopFetch()
    this.releaseOwner()
    this.releaseCandidate()
  }

  private stored(): void {
    if (this.candidate) this.accept(this.candidate.lives)
    // `fetchNextPage()` with no next page stores the data the query had, after it cancelled the running refetch.
    else if (addsPage(this.query)) this.accept(new Map())
  }

  /** An attempt of the running fetch failed, or, with an `error`, the fetch did. */
  private rejected(action: { type: string; error?: unknown }): void {
    const ended = action.type === 'error'
    // A retry goes on after the pages it got.
    if (ended || this.candidate?.lives.has(ONLY_PAGE)) this.releaseCandidate()
    if (!ended || !(action.error instanceof NetworkError)) return
    if (action.error.needsReload) this.releaseOwner()
    else this.unreachable()
  }

  private unreachable(): void {
    if (this.owner?.refetch !== 'dispatched') return
    this.owner.refetch = 'due'
    this.retryDelay = retryDelayAfter(this.retryDelay)
    this.nextFetchAt = performance.now() + this.retryDelay
  }

  /** The server can be reached again. */
  private reconnected(): void {
    if (!this.retryDelay) return
    this.retryDelay = undefined
    this.nextFetchAt = 0
    this.clearTimer()
    this.settle()
  }

  /** A fetch stored the pages of `lives`: with the owner's others that the query still holds, they take over. */
  private accept(lives: Lives): void {
    const { owner } = this
    const next: Owner = {
      lives: new Map(),
      changed: new Set(),
      refetch: 'due',
      error: undefined,
      listening: new AbortController(),
    }
    for (const page of storedPages(this.query, lives)) {
      const live = lives.get(page) ?? owner?.lives.get(page)
      if (live) next.lives.set(page, live)
      else next.changed.add(page)
    }
    this.candidate = undefined
    this.owner = next
    this.retryDelay = undefined
    if (owner) release(owner, next.lives)
    closeUnkept(lives, next.lives)
    for (const [page, live] of next.lives) this.listen(next, page, live)
  }

  private listen(owner: Owner, page: Page, live: Live<unknown>): void {
    const { signal } = owner.listening
    live.onStale(
      () => {
        owner.changed.add(page)
        this.settle()
      },
      { signal },
    )
    live.onClose(
      (err) => {
        if (!err) return
        owner.error = err
        this.settle()
      },
      { signal },
    )
    live.onReconnect(() => this.reconnected(), { signal })
  }

  /** Once no fetch runs. A running one, or one whose value isn't stored yet, replaces the owner: the event ending it
   *  settles again. */
  private settle(): void {
    const { query, owner } = this
    if (query.state.fetchStatus !== 'idle' || this.candidate) return
    this.stopFetch()
    if (owner?.error) return this.fail(owner.error)
    // A `resetQueries()` leaves no data.
    const isLive = owner && query.state.data !== undefined && isOpen(owner)
    if (isLive && owner.changed.size === 0) return
    // A refetch that ended leaves its owner when no `Live` takes over: it failed on the server, or was answered without
    // calling the telefunction (a persister's cache).
    if (isLive && owner.refetch !== 'dispatched' && query.isActive()) return this.refetchInTime(owner)
    this.releaseOwner()
    query.invalidate()
  }

  private refetchInTime(owner: Owner): void {
    // An optimistic update stays until its mutation ends.
    const isSaving = [...this.optimistic].some((mutation) => mutation.state.status === 'pending')
    if (owner.refetch === 'cancelled' && isSaving) return
    const wait = this.nextFetchAt - performance.now()
    if (wait > 0) {
      this.timer ??= setTimeout(() => {
        this.timer = undefined
        this.settle()
      }, wait)
      return
    }
    this.clearTimer()
    this.optimistic.clear()
    owner.refetch = 'dispatched'
    // The owner stays open until the refetch is stored, so that the server keeps listening to its rows meanwhile.
    void refetch(this.query)
    this.query.invalidate()
  }

  /** Gives the query the error its owner closed with. */
  private fail(error: Error): void {
    const { query } = this
    this.releaseOwner()
    query.setState({ ...query.state, status: 'error', error, errorUpdatedAt: Date.now(), isInvalidated: true })
  }

  private stopFetch(): void {
    this.fetch?.stop()
    this.fetch = undefined
  }

  private clearTimer(): void {
    clearTimeout(this.timer)
    this.timer = undefined
  }

  private releaseOwner(): void {
    this.clearTimer()
    const { owner, candidate } = this
    this.owner = undefined
    if (owner) release(owner, candidate?.lives)
  }

  private releaseCandidate(): void {
    const { owner, candidate } = this
    this.candidate = undefined
    if (candidate) closeUnkept(candidate.lives, owner?.lives)
  }
}

/** Whether every `Live` of `owner` still says when its page changes. */
function isOpen(owner: Owner): boolean {
  return [...owner.lives.values()].every((live) => !live.isClosed)
}

function release(owner: Owner, kept: Lives | undefined): void {
  owner.listening.abort()
  closeUnkept(owner.lives, kept)
}

function closeUnkept(lives: Lives, kept: Lives | undefined): void {
  for (const [page, live] of lives) if (kept?.get(page) !== live) void live.close()
}
