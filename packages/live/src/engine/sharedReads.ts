export { WatchedRead, SharedReads, copyRows }
export type { Joined }

import { ANY_TABLE, type Rows } from '../core/vocabulary.js'
import type { Watching } from '../feed/changeFeed.js'
import { LiveRead } from '../match/liveRead.js'
import type { OperandValue } from '../match/operands.js'
import type { ReadShape } from '../match/readShape.js'
import type { Router } from '../match/router.js'
import type { ConnectionSession } from './connection.js'
import type { LiveQuery, QueryWatch } from './liveQuery.js'
import type { Snapshot } from './snapshot.js'

/** A read that joined an identical one in flight: a copy of that read's result for the caller, or `undefined` when
 *  it failed or its result can't be copied (the caller then runs its own). */
type Joined = Promise<{ result: unknown } | undefined>

/** A live read in the router and the `.live()` queries watching it: identical reads share one. */
class WatchedRead {
  readonly read: LiveRead
  /** Whether it started before another host's change to its tables could reach this one: its result may lack one,
   *  whatever its tables' listeners say by the time the result comes back. */
  readonly startedUnconfirmed: boolean
  private readonly router: Router
  /** Listens to the other servers' changes to its tables (`ChangeFeed.watch()`), once more on each call. */
  private readonly listen: () => Watching
  /** Its own listening, until nobody watches it. */
  private readonly watching: Watching
  private readonly watchers = new Set<QueryWatch>()

  /** `operands`: the shape's operands' values, when already known (`undefined`: filed by no value until they are). */
  constructor(
    shape: ReadShape,
    params: readonly unknown[],
    operands: readonly OperandValue[] | undefined,
    { router, listen }: { router: Router; listen: () => Watching },
  ) {
    this.read = new LiveRead(shape, params, operands, () => {
      for (const watch of [...this.watchers]) watch.changed()
    })
    this.router = router
    this.listen = listen
    this.watching = listen()
    this.startedUnconfirmed = !this.watching.isConfirmed
    router.add(this.read)
  }

  /** The statement's result (`LiveRead.resolve()`); with its operands' values, the read is filed by them. */
  resolve(hiddenRows: Rows | undefined, state?: Rows, operands?: readonly OperandValue[]): void {
    const known = this.read.operands !== undefined
    this.read.resolve(hiddenRows, state, operands)
    if (!known && operands) this.router.refile(this.read)
  }

  /** `query` watches it too: from now on, and for what changed since it started (its result is this read's). */
  watch(query: LiveQuery): void {
    this.watchers.add(query.watch)
    query.add(this)
    if (this.read.isAffected) query.changed()
  }

  /** It sees `snapshot`, which its transaction took before it started: what changed since counts as changed while it
   *  runs, any row of its tables when a change of another host may not have reached this one. */
  sees({ takenAt, missed }: Snapshot): void {
    if (!this.watching.heardSince(takenAt)) this.read.consider(ANY_TABLE)
    for (const change of missed) this.read.consider(change)
    // Never released, as the schema's: the next such transaction finds its tables listened to.
    this.listen()
  }

  unwatch(watch: QueryWatch): void {
    this.watchers.delete(watch)
    if (this.watchers.size > 0) return
    this.router.remove(this.read)
    this.watching.release()
  }

  isWatched(): boolean {
    return this.watchers.size > 0
  }

  /** Listens to its tables until the returned `Watching` is released, watched or not. */
  keepListening(): Watching {
    return this.listen()
  }

  /** The statement failed: nobody watches what it read. */
  drop(): void {
    for (const watch of [...this.watchers]) watch.remove(this)
  }
}

/** `session`: of the connection it runs on, once it has one. */
type InFlight = {
  read: WatchedRead
  session: ConnectionSession | undefined
  joiners: ((answer: { result: unknown } | undefined) => void)[]
}

/** Only equivalent sessions can share a running read, and each caller needs its own rows. */
class SharedReads {
  private readonly inFlight = new Map<string, InFlight>()

  /** The read running now with `key`, which `query` joins. One that every query left hears of no change any more. */
  join(key: string, query: LiveQuery): Joined | undefined {
    const running = this.inFlight.get(key)
    if (!running?.read.isWatched()) return undefined
    running.read.watch(query)
    return new Promise((resolve) => running.joiners.push(resolve))
  }

  /** `read` runs now with `key`, on `session`: reads arriving until `answered()`, `failed()` or `stopJoining()` join
   *  it. */
  lead(
    key: string,
    read: WatchedRead,
    session: ConnectionSession | undefined,
  ): { answered<R>(result: R, copy: (result: R) => R | undefined): void; failed(): void } {
    const running: InFlight = { read, session, joiners: [] }
    this.inFlight.set(key, running)
    const settle = () => {
      if (this.inFlight.get(key) === running) this.inFlight.delete(key)
    }
    return {
      answered: (result, copy) => {
        settle()
        // Copied before the leader's caller gets it: an ORM may change the rows it was given.
        for (const resolve of running.joiners) {
          const own = copy(result)
          if (own === undefined) resolve(undefined)
          else resolve({ result: own })
        }
      },
      failed: () => {
        settle()
        for (const resolve of running.joiners) resolve(undefined)
      },
    }
  }

  /** A statement that may change what reads see was planned on `session`: the reads running there take no more. */
  stopJoining(session: ConnectionSession): void {
    for (const [key, running] of this.inFlight) if (running.session === session) this.inFlight.delete(key)
  }
}

/** Copies a result's rows so that callers sharing it can't see each other's changes to them: `undefined` when a value
 *  is of a class it can't copy (a custom type parser's). */
function copyRows(rows: unknown[]): unknown[] | undefined {
  try {
    return rows.map(copyValue)
  } catch {
    return undefined
  }
}

function copyValue(value: unknown): unknown {
  if (typeof value !== 'object' || value === null) return value
  const prototype = Object.getPrototypeOf(value)
  if (prototype === Date.prototype) return new Date((value as Date).getTime())
  // A `Uint8Array`, or Node's `Buffer` (whose own `slice()` makes no copy); a subclass of the app's may hold more than
  // its bytes, so it isn't copied.
  if (prototype === Uint8Array.prototype || prototype === globalThis.Buffer?.prototype)
    return Uint8Array.prototype.slice.call(value as Uint8Array)
  if (prototype === Array.prototype) return (value as unknown[]).map(copyValue)
  if (prototype === Object.prototype || prototype === null) {
    const copy = Object.fromEntries(Object.entries(value).map(([k, v]) => [k, copyValue(v)]))
    return Object.setPrototypeOf(copy, prototype)
  }
  throw new Error('Not copyable')
}
