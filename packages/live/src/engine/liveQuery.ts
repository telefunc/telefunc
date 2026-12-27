export { readLive, currentQuery, withoutCurrentQuery }
export type { LiveQuery, QueryWatch }

// The `Live` it resolves to can be sent.
import '../wire/server.js'
// slopzero-ignore edge-top-level-node-import: Workers have it, and Telefunc core imports it too
import { AsyncLocalStorage } from 'node:async_hooks'
import { getRawContext, REQUEST_CONTEXT } from 'telefunc'
import { assertUsage } from '../util/assert.js'
import { LiveCell, type Live, type LiveSource } from '../live/live.js'
import { processWide } from '../util/processWide.js'
import { Watching } from '../feed/changeFeed.js'
import type { WatchedRead } from './sharedReads.js'
import { staleSignals } from '../live/staleSignals.js'

type RequestContext = { onClose(callback: () => void): void; readonly abortSignal?: AbortSignal }
/** How a call's wait for the other servers' changes to reach this one ended: they do, they still don't
 *  (`CONFIRM_WITHIN_MS`), or its client left. */
type Confirmation = 'confirmed' | 'late' | 'aborted'

/** How long this server may take to hear the other servers' changes to a table, in ms, before its reads answer without
 *  waiting: a subscription starts, and one that dropped returns, well within it unless the connection is away. */
const CONFIRM_WITHIN_MS = 1_000

/** The `.live()` query running now: the statements it sends record their reads on it, whichever copy of this package
 *  captures them. */
const running = processWide('running', () => new AsyncLocalStorage<LiveQuery | undefined>())

/** The reads of each `.live()` query whose `Live` nobody sent, released once the query is collected. */
const queryFinalizer = processWide(
  'queryFinalizer',
  () => new FinalizationRegistry<QueryWatch>((watch) => watch.release()),
)

/** Runs `query` (the ORM's own execution of a read) and records what it reads: the `Live` it resolves to goes stale
 *  when a committed write changes that. `wrapper` names the function that makes a database's reads recordable. */
async function readLive<T>(query: () => Promise<T>, wrapper: string): Promise<Live<T>> {
  const request = getRawContext()?.[REQUEST_CONTEXT] as RequestContext | undefined
  // TODO: drop the Deno case once https://github.com/denoland/deno/pull/37204 is released.
  // Outside a telefunction call made by a client (SSR, a script), nobody can watch the result: sending it fails. But
  // Deno loses telefunc's context after a telefunction's first `await`: there, such a call records its reads too.
  if (!request && typeof (globalThis as { Deno?: unknown }).Deno !== 'object')
    return new LiveCell(await query(), [], true)
  return await readLiveWith(request, query, wrapper)
}

/** Takes `request` from its caller: on Deno, telefunc's context is gone after an `await`. */
async function readLiveWith<T>(
  request: RequestContext | undefined,
  query: () => Promise<T>,
  wrapper: string,
): Promise<Live<T>> {
  const live = new LiveQuery(request)
  try {
    // Awaited inside the scope: an ORM's query (a Drizzle builder, a Prisma `all()`) runs when awaited.
    const value = await running.run(live, async () => await query())
    assertUsage(live.hasReads(), `.live() sent no query through a database wrapped by ${wrapper}`)
    // A client that left gets no answer: its call ended already, and nothing would let go of the tables.
    if (request?.abortSignal?.aborted) {
      live.release()
      return new LiveCell(value, [live])
    }
    if (!live.needsConfirmation()) {
      live.watch.holdListening(live.takeListening())
      return new LiveCell(value, [live])
    }
    // A read may have missed another server's change. Without `request` (on Deno), it may be SSR or a script, which must
    // not wait until none can be missed.
    let confirmation: Confirmation = 'late'
    if (request) confirmation = await confirmed(live.unconfirmed(), request.abortSignal)
    if (confirmation === 'late') {
      // A client that got the `Live` fetches again once no change can be missed.
      live.watch.confirmLater(live.takeListening())
      return new LiveCell(value, [live])
    }
    live.release()
    // A client that left gets no answer.
    if (confirmation === 'aborted') return new LiveCell(value, [live])
    return await readLiveWith(request, query, wrapper)
  } finally {
    // Its tables were listened to until another run's reads listen to them, or no read can.
    live.stopListening()
  }
}

/** Waits until `watchings` are confirmed; throws once one of them can't be. */
async function confirmed(watchings: Watching[], signal: AbortSignal | undefined): Promise<Confirmation> {
  if (watchings.length === 0) return 'confirmed'
  // Counted from when the first of them started waiting: while the connection is away, only its first reads wait.
  const since = Math.min(...watchings.map((watching) => watching.unconfirmedSince))
  const remaining = since + CONFIRM_WITHIN_MS - performance.now()
  if (remaining <= 0) return 'late'
  const { promise, resolve, reject } = Promise.withResolvers<Confirmation>()
  const onAbort = () => resolve('aborted')
  signal?.addEventListener('abort', onAbort, { once: true })
  const timer = setTimeout(() => resolve('late'), remaining)
  const stop = Watching.confirmAll(watchings, () => resolve('confirmed'), reject)
  try {
    return await promise
  } finally {
    stop()
    clearTimeout(timer)
    signal?.removeEventListener('abort', onAbort)
  }
}

function currentQuery(): LiveQuery | undefined {
  return running.getStore()
}

/** Runs `fn` as if no `.live()` query were running: on Node 22, what it starts to outlive the query (a subscription, a
 *  load others wait on) would keep the query from being collected. */
function withoutCurrentQuery<T>(fn: () => T): T {
  return running.run(undefined, fn)
}

/** The live reads of one `.live()` query: until its `Live` is sent, then while a client holds it. */
class LiveQuery implements LiveSource {
  /** What its reads hold of it. */
  readonly watch = new QueryWatch(new WeakRef(this))
  /** While `readLive()` runs it: what listens to its reads' tables, watched or not. */
  private listening: Watching[] | undefined = []
  private readonly listeners = new Set<() => void>()
  private recorded = false
  /** Whether a read of it started before another host's change to its tables could reach this one. */
  private startedUnconfirmed = false
  private isChanged = false
  /** Why its tables can't be listened to, which only sending its `Live` needs. */
  private subscriptionError: { err: unknown } | undefined

  constructor(request: RequestContext | undefined) {
    queryFinalizer.register(this, this.watch, this)
    // The response didn't send the `Live`: nobody will ever watch these reads. Holds the watch, not the query: another
    // channel of the call may keep `request` open long after nobody holds the query.
    const { watch } = this
    if (request) request.onClose(() => watch.releaseIfUnsent())
  }

  /** Called by `read.watch()`. */
  add(read: WatchedRead): void {
    this.recorded = true
    this.listening?.push(read.keepListening())
    if (read.startedUnconfirmed) this.startedUnconfirmed = true
    if (this.isChanged) read.unwatch(this.watch)
    else this.watch.reads.add(read)
  }

  remove(read: WatchedRead): void {
    this.watch.remove(read)
  }

  hasReads(): boolean {
    return this.recorded
  }

  /** A committed write changed what the query read. */
  changed(): void {
    if (this.isChanged) return
    this.isChanged = true
    // The client fetches again, and that query's reads replace these.
    this.watch.unwatchReads()
    staleSignals.send(() => {
      for (const listener of this.listeners) listener()
    })
  }

  /** Its tables can't be listened to: sending its `Live` throws `err`. */
  fail(err: unknown): void {
    this.subscriptionError = { err }
  }

  subscribe(onStale: () => void): () => void {
    if (this.subscriptionError) throw this.subscriptionError.err
    // Sent: its reads hold it until the client lets go of its `Live`.
    queryFinalizer.unregister(this)
    this.watch.hold(this)
    if (this.isChanged) queueMicrotask(onStale)
    else this.listeners.add(onStale)
    return () => {
      this.listeners.delete(onStale)
      if (this.listeners.size === 0) this.watch.unwatchReads()
    }
  }

  /** Nobody can watch its `Live` any more: its reads' tables aren't listened to for it either. */
  release(): void {
    queryFinalizer.unregister(this)
    this.watch.release()
  }

  /** Whether its result may lack another host's change: one of its reads started before such a change could reach
   *  this one, or still can't. */
  needsConfirmation(): boolean {
    return this.startedUnconfirmed || this.unconfirmed().length > 0
  }

  /** What listens to tables of its reads that another host's change may not reach yet. */
  unconfirmed(): Watching[] {
    return this.listening?.filter((watching) => !watching.isConfirmed) ?? []
  }

  /** Hands over what listens to its reads' tables: `stopListening()` no longer releases it. */
  takeListening(): Watching[] {
    const listening = this.listening ?? []
    this.listening = []
    return listening
  }

  stopListening(): void {
    for (const watching of this.listening ?? []) watching.release()
    this.listening = undefined
  }
}

/** A `.live()` query as the reads it watches hold it: weakly until its `Live` is sent, so that a query whose `Live`
 *  nobody sends is collected. */
class QueryWatch {
  readonly reads = new Set<WatchedRead>()
  private query: WeakRef<LiveQuery> | LiveQuery
  /** What listens to its reads' tables until it's released (`holdListening()`). */
  private handoff: Watching[] = []
  private stopConfirming = () => {}

  constructor(query: WeakRef<LiveQuery>) {
    this.query = query
  }

  /** A committed write changed what the query read. */
  changed(): void {
    const query = this.query instanceof WeakRef ? this.query.deref() : this.query
    if (query) query.changed()
    else this.release()
  }

  /** Its `Live` was sent: the reads hold the query until it releases them. */
  hold(query: LiveQuery): void {
    this.query = query
  }

  /** The query no longer watches `read`. */
  remove(read: WatchedRead): void {
    read.unwatch(this)
    this.reads.delete(read)
  }

  /** Its reads no longer tell it what changed: it went stale, or nobody watches it. */
  unwatchReads(): void {
    for (const read of this.reads) read.unwatch(this)
    this.reads.clear()
  }

  release(): void {
    this.unwatchReads()
    this.stopConfirming()
    for (const watching of this.handoff.splice(0)) watching.release()
  }

  /** `watchings` keep its reads' tables listened to until it's released: the client's next fetch, once it went stale,
   *  finds them listened to, with no change to them missed meanwhile. */
  holdListening(watchings: Watching[]): void {
    this.handoff = watchings
  }

  /** Its reads' tables aren't listened to yet: a client that gets its `Live` fetches again once they are.
   *  `watchings` keep them listened to until released (`holdListening()`). */
  confirmLater(watchings: Watching[]): void {
    // Its snapshot may lack a change made meanwhile.
    this.holdListening(watchings)
    this.stopConfirming = Watching.confirmAll(
      watchings,
      () => this.changed(),
      (err) => this.fail(err),
    )
  }

  /** Its tables can't be listened to: sending its `Live` throws `err`, and a client that got it fetches again. */
  fail(err: unknown): void {
    this.release()
    if (this.query instanceof WeakRef) this.query.deref()?.fail(err)
    else this.query.changed()
  }

  /** The response ended without sending its `Live`. */
  releaseIfUnsent(): void {
    if (this.query instanceof WeakRef) this.release()
  }
}
