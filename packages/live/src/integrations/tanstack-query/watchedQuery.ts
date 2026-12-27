export { WatchedQuery }
export type { Fetching }

import type { Query, QueryCacheNotifyEvent } from '@tanstack/query-core'
import type { Live } from '../../live/live.js'
import { REFETCH_WINDOW } from '../../live/refetcher.js'
import { isRejected, isStored, ONLY_PAGE, refetch, storedPages, type Page } from './queries.js'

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
/** The running fetch, and what stops listening to its signal. */
type Fetch = { signal: AbortSignal; stop: () => void }
/** A running fetch of a query, one page at a time. */
type Fetching = {
  offer(page: Page, live: Live<unknown>): void
  /** The `Live` of `page` when it needs no fetch: another page's change started the refetch. */
  unchanged(page: Page): Live<unknown> | undefined
}

/** A query `watch()` fetches: refetched once the `Live`s of its data go stale. They stay open until the cache accepts
 *  their replacements, even across fetch retries. */
class WatchedQuery {
  private readonly query: Query
  /** Called once it holds nothing any more, or its query left the cache. */
  private readonly forget: () => void
  private owner: Owner | undefined
  private candidate: Candidate | undefined
  private fetch: Fetch | undefined
  private lastFetchStart = 0
  private timer: ReturnType<typeof setTimeout> | undefined

  constructor(query: Query, forget: () => void) {
    this.query = query
    this.forget = forget
  }

  /** Tracks a running fetch across its pages and retry attempts until it stores, fails terminally, or is cancelled. */
  start(signal: AbortSignal): Fetching {
    this.clearTimer()
    this.lastFetchStart = performance.now()
    this.watchFetch(signal)
    return {
      offer: (page, live) => this.offer(signal, page, live),
      unchanged: (page) => {
        if (!this.owner?.dispatched || this.owner.changed.has(page)) return undefined
        const live = this.owner.lives.get(page)
        if (live) this.offer(signal, page, live)
        return live
      },
    }
  }

  private offer(signal: AbortSignal, page: Page, live: Live<unknown>): void {
    if (this.candidate?.signal !== signal) {
      this.releaseCandidate()
      this.candidate = { lives: new Map(), signal }
    }
    const { lives } = this.candidate
    const before = lives.get(page)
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
      this.releaseIfSpent()
      // No `Live` keeps the data up to date: the next mount fetches it again.
      if (!this.isOpen()) this.query.invalidate()
      else this.flush()
      this.forgetIfEmpty()
    }
    signal.addEventListener('abort', onAbort, { once: true })
    this.fetch = { signal, stop: () => signal.removeEventListener('abort', onAbort) }
  }

  onCacheEvent(event: QueryCacheNotifyEvent): void {
    if (event.type === 'removed') return this.removed()
    // Its last observer may have left while a refetch waited.
    if (event.type === 'observerRemoved') return this.flush()
    if (event.type !== 'updated') return
    if (this.candidate && isStored(event)) return this.accept(this.candidate)
    if (isRejected(event)) this.rejected(event.action.type === 'error')
    // Not our own `invalidate()`, which precedes the refetch.
    if (event.action.type !== 'invalidate') this.releaseIfSpent()
    this.flush()
    this.forgetIfEmpty()
  }

  private removed(): void {
    this.forget()
    this.clearTimer()
    this.stopFetch()
    this.releaseOwner()
    this.releaseCandidate()
  }

  /** An attempt of the running fetch failed, or, `ended`, the fetch did. */
  private rejected(ended: boolean): void {
    // A retry goes on after the pages it got.
    if (ended || this.candidate?.lives.has(ONLY_PAGE)) this.releaseCandidate()
    // Another fetch may have started.
    if (!ended || this.query.state.fetchStatus !== 'idle') return
    this.stopFetch()
    // The refetch its owner going stale started failed, or its owner closed: no `Live` keeps the data up to date.
    if (this.owner?.dispatched || !this.isOpen()) this.releaseOwner()
  }

  /** The fetch stored `candidate`'s pages: with the owner's others that the query still holds, they take over. */
  private accept(candidate: Candidate): void {
    const { owner } = this
    const next: Owner = {
      lives: new Map(),
      changed: new Set(),
      dispatched: false,
      error: undefined,
      listening: new AbortController(),
    }
    for (const page of storedPages(this.query, candidate.lives)) {
      const live = candidate.lives.get(page) ?? owner?.lives.get(page)
      if (live) next.lives.set(page, live)
      else next.changed.add(page)
    }
    if (this.fetch?.signal === candidate.signal) this.stopFetch()
    this.candidate = undefined
    this.owner = next
    if (owner) release(owner, next.lives)
    closeUnkept(candidate.lives, next.lives)
    for (const [page, live] of next.lives) this.listen(next, page, live)
    this.flush()
  }

  private listen(owner: Owner, page: Page, live: Live<unknown>): void {
    const { signal } = owner.listening
    live.onStale(
      () => {
        owner.changed.add(page)
        this.flush()
      },
      { signal },
    )
    live.onClose(
      (err) => {
        if (!err) return
        owner.error = err
        this.flush()
      },
      { signal },
    )
  }

  /** Gives the query the error its owner closed with. Once its owner went stale, refetches it while an observer shows
   *  it, else marks it for the next mount to fetch and lets go of the owner. A running fetch, or one whose value isn't
   *  stored yet, replaces the owner: the event ending that fetch flushes again. */
  private flush(): void {
    const { query, owner } = this
    if (query.state.fetchStatus !== 'idle' || this.candidate || !owner) return
    if (owner.error) return this.fail(owner.error)
    if (owner.dispatched || owner.changed.size === 0) return
    if (!query.isActive()) {
      this.clearTimer()
      this.releaseOwner()
      query.invalidate()
      this.forgetIfEmpty()
      return
    }
    const wait = this.lastFetchStart + REFETCH_WINDOW - performance.now()
    if (wait > 0) {
      this.timer ??= setTimeout(() => {
        this.timer = undefined
        this.flush()
      }, wait)
      return
    }
    this.clearTimer()
    // Before `invalidate()`, whose event flushes again.
    owner.dispatched = true
    // The owner stays open until the refetch is stored, so that the server keeps listening to its rows meanwhile.
    query.invalidate()
    void refetch(query)
  }

  private fail(error: Error): void {
    const { query } = this
    this.clearTimer()
    this.releaseOwner()
    query.setState({ ...query.state, status: 'error', error, errorUpdatedAt: Date.now(), isInvalidated: true })
    this.forgetIfEmpty()
  }

  /** The refetch its owner going stale started ended with no `Live` to take over: cancelled, or answered without calling
   *  the telefunction (a persister's cache). The query stays invalidated for its next fetch, which makes it live again. */
  private releaseIfSpent(): void {
    if (this.query.state.fetchStatus !== 'idle' || this.candidate || !this.owner?.dispatched) return
    this.clearTimer()
    this.releaseOwner()
    this.query.invalidate()
  }

  private forgetIfEmpty(): void {
    if (!this.owner && !this.candidate && !this.fetch && !this.timer) this.forget()
  }

  /** Whether every `Live` of its owner still says when its page changes. */
  private isOpen(): boolean {
    return this.owner !== undefined && [...this.owner.lives.values()].every((live) => !live.isClosed)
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

function release(owner: Owner, kept: Lives | undefined): void {
  owner.listening.abort()
  closeUnkept(owner.lives, kept)
}

function closeUnkept(lives: Lives, kept: Lives | undefined): void {
  for (const [page, live] of lives) if (kept?.get(page) !== live) void live.close()
}
