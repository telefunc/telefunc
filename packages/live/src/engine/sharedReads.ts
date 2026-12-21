export { WatchedRead, SharedReads, keyOfValues, copyRows }
export type { Joined }

import type { LiveQuery, QueryWatch } from './liveQuery.js'
import type { Watching } from '../feed/changeFeed.js'
import { LiveRead } from '../match/liveRead.js'
import type { OperandValue } from '../match/operands.js'
import type { ReadShape } from '../match/readShape.js'
import type { Router } from '../match/router.js'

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
  resolve(
    hiddenRows: (string | null)[][] | undefined,
    state?: (string | null)[][],
    operands?: readonly OperandValue[],
  ): void {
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

  unwatch(watch: QueryWatch): void {
    this.watchers.delete(watch)
    if (this.watchers.size > 0) return
    this.router.remove(this.read)
    this.watching.release()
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

/** `connection`: the one it runs on, once it has one. */
type InFlight = {
  read: WatchedRead
  connection: object | undefined
  joiners: ((answer: { result: unknown } | undefined) => void)[]
}

/**
 * The live reads running now on one database, by what makes two of them return the same rows: the statement sent,
 * its parameters, and the form the driver returns rows in. Sessions are part of it too: two connections of one
 * wrapped database start alike, and every statement on them is seen, so a read shares only on a connection no statement
 * may have changed the session of (`SET`, `set_config()`, a `DO` block, a procedure, a function of the app's) since
 * it started or since `RESET ALL` / `DISCARD ALL`; a change set `LOCAL` ends with its transaction. A read in a
 * transaction never shares: it sees the transaction's writes and snapshot. A read that waits for a pool's connection
 * shares only while no connection of the pool changed its session, and none of the pool shares once a statement may
 * have changed how its sessions start (`ALTER ROLE … SET`), or on postgres.js, which doesn't tell which connection ran a
 * statement, once any statement may have changed one.
 *
 * The first read runs; one arriving while it runs gets a copy of its result and watches it, so N clients refetching
 * one query send it once. Each telefunction still runs, with its own checks, for each client. A read that something
 * else was planned after on its connection takes no more: what comes after runs after that.
 */
class SharedReads {
  private readonly inFlight = new Map<string, InFlight>()

  /** The read running now with `key`, which `query` joins. */
  join(key: string, query: LiveQuery): Joined | undefined {
    const running = this.inFlight.get(key)
    if (!running) return undefined
    running.read.watch(query)
    return new Promise((resolve) => running.joiners.push(resolve))
  }

  /** `read` runs now with `key`, on `connection`: reads arriving until `answered()`, `failed()` or `stopJoining()` join
   *  it. */
  lead(
    key: string,
    read: WatchedRead,
    connection?: object,
  ): { answered<R>(result: R, copy: (result: R) => R | undefined): void; failed(): void } {
    const running: InFlight = { read, connection, joiners: [] }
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
          resolve(own === undefined ? undefined : { result: own })
        }
      },
      failed: () => {
        settle()
        for (const resolve of running.joiners) resolve(undefined)
      },
    }
  }

  /** A statement that may change what reads see was planned on `connection`: the reads running there take no more. */
  stopJoining(connection: object): void {
    for (const [key, running] of this.inFlight) if (running.connection === connection) this.inFlight.delete(key)
  }
}

/** The identity of a read's parameters, or `undefined` for one that can't be compared safely. */
function keyOfValues(values: readonly unknown[]): string | undefined {
  try {
    return JSON.stringify(values, function (this: Record<string, unknown>, key, value: unknown) {
      // The value before `toJSON()`: a `Date` and its ISO string are different parameters. Tagged with a NUL, which
      // no Postgres text holds.
      const original = this[key]
      if (original instanceof Date) return `\0date:${original.getTime()}`
      if (typeof original === 'bigint') return `\0bigint:${original}`
      if (original instanceof Uint8Array) return `\0bytes:${original.join()}`
      // JSON writes `NaN` and the infinities as `null`, and `-0` as `0`.
      if (typeof original === 'number' && (!Number.isFinite(original) || Object.is(original, -0)))
        return `\0number:${Object.is(original, -0) ? '-0' : original}`
      if (original === null || ['string', 'number', 'boolean', 'undefined'].includes(typeof original)) return value
      if (Array.isArray(original) || Object.getPrototypeOf(original) === Object.prototype) return value
      throw new Error('Not comparable')
    })
  } catch {
    return undefined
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
