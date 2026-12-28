export { SyncCapture }
export type { TransactionFunction }

import type { Rows } from '../../../core/vocabulary.js'
import type { ConnectionSession } from '../../../engine/connection.js'
import type { SyncConnection } from '../../../engine/engine.js'
import type { LiveDatabase } from '../../../engine/liveDatabase.js'
import { currentQuery } from '../../../engine/liveQuery.js'
import type { AppStatement, FollowUp } from '../../../engine/statement.js'
import { assert, assertUsage } from '../../../util/assert.js'
import { SyncCall, valuesOf, type RowsKind, type SyncStatement } from './call.js'
import { onFirstStep, whenDone } from './iterators.js'

/** A SQLite driver that answers at once on its one connection (better-sqlite3, bun:sqlite, node:sqlite), as its capture
 *  sees it. */
type SyncSqlite = {
  readonly db: object
  readonly inTransaction: () => boolean
  /** Prepares a query of ours, whose rows come as arrays of text. */
  readonly prepare: SyncConnection['prepare']
  readonly exec: (text: string) => void
}

/** A transaction function, with one of each behavior (`deferred`, …) on it, as `db.transaction(fn)` makes on
 *  better-sqlite3 and bun:sqlite. */
type TransactionFunction<Behavior extends string> = ((...args: unknown[]) => unknown) &
  Record<Behavior, (...args: unknown[]) => unknown>

type Native<Result> = (...params: unknown[]) => Result

/** The savepoint the driver's transaction function sets inside another, as told to the session. */
const SAVEPOINT = '__live'

/** Captures what the app sends through a synchronous SQLite driver. Its catalog loads now: the driver answers at once,
 *  so no statement waits. */
class SyncCapture {
  private readonly driver: SyncSqlite
  private readonly live: LiveDatabase
  private readonly session: ConnectionSession
  private readonly ours: SyncConnection
  /** The writes read through `iterate()` that ran and haven't ended: outside a transaction, SQLite commits the
   *  statements of the connection once they all ended. */
  private openWrites = 0

  constructor(driver: SyncSqlite, live: LiveDatabase) {
    assertUsage(!driver.inTransaction(), 'Wrap the SQLite database outside of a transaction.')
    this.driver = driver
    this.live = live
    this.session = live.session(driver.db)
    this.ours = { prepare: driver.prepare, value: (text) => this.valueOf(text), exec: driver.exec }
    this.ready()
  }

  /** What `prepare` makes of a statement of the app's: SQLite prepares no write to a table whose columns another
   *  connection changed since the change log was opened, nor one after a rollback brought back such a log. */
  prepared<T>(prepare: () => T): T {
    this.ready()
    try {
      return prepare()
    } catch (err) {
      if (!this.live.schemaChangedElsewhere(this.driver.db, this.ours)) throw err
      return prepare()
    }
  }

  /** The app's statement method `name`, `native`, which returns rows as `rowsKind()` says when called. */
  method(statement: SyncStatement, native: Native<unknown>, name: string, rowsKind: () => RowsKind): Native<unknown> {
    return (...params) => {
      const call = this.call(statement, params, rowsKind())
      const send = () => call.send(name, () => native(...params))
      return this.run(call.planned, send, (result) => call.takeHidden(name, result))
    }
  }

  /** The app's statement method `iterate`, which runs its statement as its rows are read: a read outside `.live()` gets
   *  the driver's own iterator. */
  iterate(
    statement: SyncStatement,
    native: Native<Iterator<unknown>>,
    rowsKind: () => RowsKind,
  ): Native<Iterator<unknown>> {
    return (...params) => {
      const call = this.call(statement, params, rowsKind())
      const { planned } = call
      if (planned.effect?.kind === 'read' && planned.effect.unwatched) return this.run(planned, () => native(...params))
      const rows = this.sent(planned, () => call.send('iterate', () => native(...params)) as Iterator<unknown>)
      if (planned.effect?.kind === 'loggedWrite') return this.writtenRows(call, rows)
      // Done once its iterator ran out, was closed or failed.
      return whenDone(rows, {
        row: (row) => call.keepHidden(row),
        succeeded: () => this.settle(planned, planned.succeeded(call.keptRows), 'commit'),
        failed: () => this.settle(planned, planned.failed('refused'), 'rollback'),
      })
    }
  }

  /** Text of the app's that may hold several statements, run as written with its `params` through `send`. One that holds
   *  both writes and transaction statements runs a statement at a time, as `send` would run them: the change log is
   *  read after each write, before the transaction statements after it. */
  exec(text: string, params: unknown[], send: (text: string) => unknown): unknown {
    this.ready()
    const steps = params.length === 0 && this.live.split(text, 'transaction')
    if (!steps) {
      const values = valuesOf(text, params) ?? []
      return this.run(this.live.statementFor(this.driver.db, text, values, { rewrite: false }), () => send(text))
    }
    let result: unknown
    for (const step of steps) result = this.exec(step, [], send)
    return result
  }

  /** `db.transaction()`: each transaction function `native` makes, and each of its `behaviors`, runs `BEGIN` (or a
   *  savepoint, inside another) and its end past the statements the capture sees. */
  transactions<Behavior extends string>(
    native: (fn: Native<unknown>) => TransactionFunction<Behavior>,
    behaviors: readonly Behavior[],
  ): (fn: Native<unknown>) => TransactionFunction<Behavior> {
    return (fn) => {
      const made = native(fn)
      const wrapped = this.transaction(made) as TransactionFunction<Behavior>
      const byBehavior: Record<Behavior, unknown> = wrapped
      for (const behavior of behaviors) byBehavior[behavior] = this.transaction(made[behavior])
      return wrapped
    }
  }

  /** A transaction function that calls `call` on what it's called on, as the driver's own does. */
  private transaction(call: Native<unknown>): Native<unknown> {
    const { driver, session } = this
    return function (this: unknown, ...args: unknown[]) {
      const nested = driver.inTransaction()
      if (nested) session.savepoint(SAVEPOINT)
      else session.begin()
      let result: unknown
      try {
        result = call.apply(this, args)
      } catch (err) {
        if (nested) {
          session.rollbackTo(SAVEPOINT)
          session.release(SAVEPOINT)
        } else session.rollback()
        throw err
      }
      if (nested) session.release(SAVEPOINT)
      else session.commit()
      return result
    }
  }

  private call(statement: SyncStatement, params: unknown[], rows: RowsKind): SyncCall {
    this.ready()
    // A live read listens to the tables it names: another connection may have made them since.
    if (currentQuery()) this.live.schemaChangedElsewhere(this.driver.db, this.ours)
    return new SyncCall(this.live, this.driver.db, statement, params, rows)
  }

  /** The `rows` of a write read through `iterate()`, which runs it on the first step, and outside a transaction commits
   *  once the connection's statements all ended: its changes, and those of the statements run meanwhile, count from
   *  then. Closed before its first step, it never runs. */
  private writtenRows(call: SyncCall, rows: Iterator<unknown>): Iterator<unknown> {
    const { planned } = call
    const close = rows.return?.bind(rows)
    const watched = whenDone(rows, {
      row: (row) => call.keepHidden(row),
      succeeded: () => {
        this.openWrites--
        // Its changes join the transaction, which ends with the connection's last statement.
        this.runNext(planned, planned.succeeded(call.keptRows))
        this.reconcile('commit')
      },
      failed: () => {
        this.openWrites--
        this.settle(planned, planned.failed('refused'), 'rollback')
      },
    })
    return onFirstStep(watched, close, () => this.openWrites++)
  }

  /** Runs a statement of the app's through `send`, then what it needs next. */
  private run<T>(statement: AppStatement, send: () => T, hiddenRows: (result: T) => Rows = () => []): T {
    const result = this.sent(statement, send)
    this.settle(statement, statement.succeeded(hiddenRows(result)), 'commit')
    return result
  }

  /** Sends a statement of the app's through `send`; if it failed, runs what it needs next. */
  private sent<T>(statement: AppStatement, send: () => T): T {
    const { effect } = statement
    if (effect?.kind === 'loggedWrite') this.live.readyToWrite(this.driver.db, this.ours, effect)
    try {
      return send()
    } catch (err) {
      this.settle(statement, statement.failed('refused'), 'rollback')
      throw err
    }
  }

  /** After a statement of the app's: the transaction the driver is in, then what the statement needs next. */
  private settle(statement: AppStatement, followUps: FollowUp[], ended: 'commit' | 'rollback'): void {
    this.reconcile(ended)
    this.runNext(statement, followUps)
  }

  private reconcile(ended: 'commit' | 'rollback'): void {
    this.session.reconcile(this.driver.inTransaction() || this.openWrites > 0, ended)
  }

  /** What `statement` needs after it: its change log read, then its queries of ours. */
  private runNext(statement: AppStatement, followUps: FollowUp[]): void {
    if (statement.effect?.kind === 'loggedWrite') statement.effect.readLog()
    for (const followUp of followUps) this.runFollowUp(followUp)
  }

  private runFollowUp({ text, values, done }: FollowUp): void {
    let rows: Rows | undefined
    try {
      rows = this.driver.prepare(text)(values)
    } catch {
      rows = undefined
    }
    done(rows)
  }

  private ready(): void {
    this.live.readySync(this.driver.db, this.ours)
  }

  private valueOf(text: string): string {
    const [row] = this.driver.prepare(text)([])
    assert(row)
    const [value] = row
    assert(value !== undefined)
    assert(value !== null)
    return String(value)
  }
}
