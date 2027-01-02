export { derived, LiveCell, LIVE, Closing, runCallback, callEach, callOnce }
export type { Live, LiveCloseCallback, LiveSource }

import { createDeferred, Listeners } from 'telefunc/__internal'
import { assertUsage } from '../util/assert.js'
import { processWide } from '../util/processWide.js'

/** Marks a server-side `LiveCell`, for the response replacer to find. */
const LIVE = Symbol.for('@telefunc/live/LiveCell')

/**
 * A live value: `.data` is the snapshot the telefunction read. Returned from a telefunction and given an `onChange()`
 * callback, it fetches itself again in the browser each time a write may have changed what it read, and calls its
 * `onChange()` callbacks after each refetch that succeeded.
 *
 * ```ts
 * export async function onLoad() {
 *   const user = getSignedInUser()
 *   return db.select().from(todos).where(eq(todos.userId, user.id)).live() // Promise<Live<Todo[]>>
 * }
 *
 * const list = await onLoad()
 * const rows = useSyncExternalStore(list.onChange, () => list.data)
 * ```
 */
type Live<T> = {
  readonly data: T
  /** `false` while Telefunc reconnects, and once it closed. On the server (SSR), `true` until it closes. */
  readonly isConnected: boolean
  readonly isClosed: boolean
  /** Resolves once it closed: to `null` after `close()`, to the error that ended it otherwise. */
  readonly closed: Promise<Error | null>
  /** Calls `callback` after each refetch that succeeded, and when `isConnected` or `isClosed` changes. Returns what
   *  removes it, as aborting `signal` does. */
  onChange(callback: () => void, opts?: { signal?: AbortSignal }): () => void
  /** Calls `callback` once when `data` may be stale, without refetching, so a caller can fetch it again itself. Cannot
   *  be combined with `onChange()`. */
  onStale(callback: () => void, opts?: { signal?: AbortSignal }): () => void
  /** Calls `callback` when the page can't reach the server; it reconnects by itself. Never on the server (SSR). */
  onDisconnect(callback: () => void, opts?: { signal?: AbortSignal }): () => void
  /** Calls `callback` when the page reaches the server again. */
  onReconnect(callback: () => void, opts?: { signal?: AbortSignal }): () => void
  /** Calls `callback` once it closed, at once if it is closed already. Returns what removes it. */
  onClose(callback: LiveCloseCallback, opts?: { signal?: AbortSignal }): () => void
  /** Stops fetching it again. */
  close(): Promise<Error | null>
}

/** `err` is `null` after `close()`, else what ended it: an `Abort()` the telefunction threw on a refetch, for example. */
type LiveCloseCallback = (err: Error | null) => void | Promise<void>

/** What tells a `LiveCell` its value went stale, once someone watches it: the live reads of one `.live()` query.
 *  `subscribe` returns `stop`; `release` lets go of all the source holds, once the client let go of the value. */
type LiveSource = { subscribe(onStale: () => void): () => void; release(): void }

/**
 * Derives a live value from others: `.data` read inside `compute` makes that value a dependency, and the derived
 * value goes stale when any dependency does.
 *
 * ```ts
 * const summary = derived(() => ({ open: todos.data.filter((t) => !t.done).length }))
 * ```
 *
 * `compute` runs once, now: when a dependency goes stale, the client fetches again and the telefunction derives anew.
 */
function derived<R>(compute: () => R): Live<R> {
  return LiveCell.derived(compute)
}

/** The values `.data` reads register on, one frame per `derived()` running: a value of another copy of this package
 *  registers on the same frames. */
const tracking = processWide('tracking', (): Set<LiveCell<unknown>>[] => [])

/** The server side of a `Live<T>`. Its live reads are filed in the router before their SQL runs, so that a write
 *  committing meanwhile is seen; the `Live` listens to them once the response sends it, and stops when the client lets
 *  go of it (`release()`). Called on the server (SSR), it is the snapshot alone: it never changes. */
class LiveCell<T> implements Live<T> {
  readonly [LIVE] = true
  /** Until the response sends it: then only whether it went stale is watched, for as long as the client holds it. */
  private value: T | undefined
  /** What says the value went stale: the live reads it was computed from. They hold no rows. */
  private readonly sources: LiveSource[]
  /** Read by `.live()` outside a telefunction call: nothing tells a client it went stale, so it can't be sent. */
  readonly isUntracked: boolean
  private isSent = false
  private stops: (() => void)[] = []
  private staleCallbacks = new Listeners<() => void>()
  /** Tells the client it went stale: set by the response once it opened the channel, apart from the `onStale()`
   *  callbacks, so that `close()` never keeps the client from fetching again. */
  notifyClient = () => {}
  private readonly closing = new Closing()

  constructor(value: T, sources: LiveSource[] = [], isUntracked = false) {
    this.value = value
    this.sources = sources
    this.isUntracked = isUntracked
  }

  get isConnected(): boolean {
    return !this.isClosed
  }

  get isClosed(): boolean {
    return this.closing.isClosed
  }

  get closed(): Promise<Error | null> {
    return this.closing.closed
  }

  /** Calls `callback` as it closes only: this value doesn't change. */
  onChange = (callback: () => void, opts?: { signal?: AbortSignal }): (() => void) =>
    this.closing.onChange(callback, opts)

  onDisconnect = (): (() => void) => () => {}

  onReconnect = (): (() => void) => () => {}

  onClose = (callback: LiveCloseCallback, opts?: { signal?: AbortSignal }): (() => void) =>
    this.closing.onClose(callback, opts)

  close = (): Promise<Error | null> => {
    this.staleCallbacks.clear()
    return this.closing.close(null)
  }

  static derived<R>(compute: () => R): LiveCell<R> {
    const frame = new Set<LiveCell<unknown>>()
    tracking.push(frame)
    let value: R
    try {
      value = compute()
    } finally {
      tracking.pop()
    }
    // The sources, not the values read: a derived value watched by a client keeps no rows.
    const sources = new Set<LiveSource>()
    let isUntracked = false
    for (const cell of frame) {
      if (cell.isUntracked) isUntracked = true
      for (const source of cell.sources) sources.add(source)
    }
    return new LiveCell(value, [...sources], isUntracked)
  }

  get data(): T {
    tracking[tracking.length - 1]?.add(this)
    return this.value as T
  }

  /** The response sends this value: returns it, lets go of it, and starts watching its sources. */
  send(): T {
    assertUsage(!this.isSent, 'A `Live` is sent once: return a new one from each telefunction call.')
    try {
      for (const source of this.sources) this.stops.push(source.subscribe(() => this.stale()))
    } catch (err) {
      this.release()
      throw err
    }
    const value = this.value as T
    this.isSent = true
    this.value = undefined
    return value
  }

  /** Calls `callback` once, when the value goes stale after the response sent it: on the server (SSR), never. */
  onStale = (callback: () => void, opts?: { signal?: AbortSignal }): (() => void) => {
    // A closed value, or one read outside a telefunction call, never goes stale.
    if (this.isClosed || this.isUntracked) return () => {}
    return this.staleCallbacks.add(callback, opts)
  }

  /** The client let go of it, after taking over the value it fetched again, if any: the watching stops, and its
   *  sources stop listening. */
  release(): void {
    this.stopWatching()
    this.notifyClient = () => {}
    this.staleCallbacks.clear()
    for (const source of this.sources) source.release()
  }

  /** Its first source going stale stops the watching: the client fetches a new value, which watches anew. The sources
   *  are released only once the client let go of this one (`release()`). */
  private stale(): void {
    if (this.stops.length === 0) return
    this.stopWatching()
    void runCallback(this.notifyClient)
    const callbacks = this.staleCallbacks
    this.staleCallbacks = new Listeners()
    callOnce(callbacks)
  }

  private stopWatching(): void {
    for (const stop of this.stops) stop()
    this.stops = []
  }
}

/** How a `Live` closes: `closed`, `isClosed`, and the `onClose()` callbacks, which closing waits for. It calls the
 *  `onChange()` callbacks before them. */
class Closing {
  readonly changeCallbacks = new Listeners<() => void>()
  private readonly callbacks = new Listeners<LiveCloseCallback>()
  /** What it closed with, once it started closing. */
  private ended: { err: Error | null } | undefined
  private readonly completion = createDeferred<Error | null>()

  get closed(): Promise<Error | null> {
    return this.completion.promise
  }

  get isClosed(): boolean {
    return this.ended !== undefined
  }

  onChange(callback: () => void, opts?: { signal?: AbortSignal }): () => void {
    if (this.ended) return () => {}
    return this.changeCallbacks.add(callback, opts)
  }

  onClose(callback: LiveCloseCallback, opts?: { signal?: AbortSignal }): () => void {
    if (!this.ended) return this.callbacks.add(callback, opts)
    const { err } = this.ended
    if (!opts?.signal?.aborted) void runCallback(() => callback(err))
    return () => {}
  }

  /** Calls the callbacks, and resolves `closed` once they settled. Only the first call closes. */
  close(err: Error | null): Promise<Error | null> {
    if (!this.ended) {
      this.ended = { err }
      callOnce(this.changeCallbacks)
      void this.runCallbacks(err)
    }
    return this.closed
  }

  private async runCallbacks(err: Error | null): Promise<void> {
    const running: Promise<void>[] = []
    for (const { listener } of this.callbacks.list()) if (listener) running.push(runCallback(() => listener(err)))
    this.callbacks.clear()
    await Promise.all(running)
    this.completion.resolve(err)
  }
}

/** Calls each of `callbacks`, skipping one removed by another meanwhile. */
function callEach(callbacks: Listeners<() => void>): void {
  for (const registration of callbacks.list()) if (registration.listener) void runCallback(registration.listener)
}

/** Calls each of `callbacks` once, then removes them all. */
function callOnce(callbacks: Listeners<() => void>): void {
  callEach(callbacks)
  callbacks.clear()
}

/** Calls `callback` at once. A callback that throws, or returns a promise that rejects, is reported, and the others still
 *  run. */
async function runCallback(callback: () => unknown): Promise<void> {
  try {
    await callback()
  } catch (callbackErr) {
    console.error(callbackErr)
  }
}
