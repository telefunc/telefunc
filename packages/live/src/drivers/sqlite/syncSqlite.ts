export { captureSyncSqlite }
export type { RowsKind, TransactionFunction }

import type { Rows } from '../../core/vocabulary.js'
import { assert, assertUsage } from '../../util/assert.js'
import type { LiveDatabase } from '../../engine/liveDatabase.js'
import { paramValues } from '../../dialects/sqlite/tokens.js'
import type { AppStatement, FollowUp } from '../../engine/statement.js'
import { hiddenNames, keepHiddenValues, takeHiddenValues } from '../hiddenColumns.js'

/** A SQLite driver that answers at once on its one connection (better-sqlite3, bun:sqlite), as its capture sees it. */
type SyncSqlite = {
  readonly db: object
  readonly inTransaction: () => boolean
  /** Runs our statement and returns its rows as arrays of text. */
  readonly rows: (text: string, values: unknown[]) => Rows
  readonly exec: (text: string) => void
}

/** A statement the app prepared. */
type SyncStatement = {
  readonly text: string
  /** Prepares `text` (ours) in the modes the app's statement is in. */
  readonly prepare: (text: string) => object
}

/** The savepoint the driver's transaction function sets inside another, as told to the session. */
const SAVEPOINT = '__live'

/** How a method returns rows: as objects, as arrays, or in a form whose last columns can't be taken (one value per
 *  row, nested by table, as bytes, or as they're read). */
type RowsKind = 'objects' | 'arrays' | 'other'

/** A transaction function, with one of each behavior (`deferred`, …) on it, as `db.transaction(fn)` makes on
 *  better-sqlite3 and bun:sqlite. */
type TransactionFunction<Behavior extends string> = ((...args: unknown[]) => unknown) &
  Record<Behavior, (...args: unknown[]) => unknown>

/** Captures a synchronous SQLite driver; its catalog loads now: the driver answers at once, so no statement waits. */
function captureSyncSqlite(driver: SyncSqlite, live: LiveDatabase) {
  assertUsage(!driver.inTransaction(), 'Wrap the SQLite database outside of a transaction.')
  const { db } = driver
  /** The one value our query `text` returns (a count, or JSON), as text. */
  const valueOf = (text: string) => {
    const [row] = driver.rows(text, [])
    assert(row)
    const [value] = row
    assert(value !== undefined)
    assert(value !== null)
    return String(value)
  }
  const ready = () => live.readySync(db, { query: valueOf, exec: driver.exec })
  const runFollowUp = ({ text, values, done }: FollowUp) => {
    let rows: Rows | undefined
    try {
      rows = driver.rows(text, values)
    } catch {
      rows = undefined
    }
    done(rows)
  }
  /** Sends a statement of the app's through `send` once `statement` planned it; what it needs next if it failed. */
  const sent = <T>(statement: AppStatement, send: () => T): T => {
    try {
      return send()
    } catch (err) {
      settle(statement.failed(), 'rollback')
      throw err
    }
  }
  /** Runs a statement of the app's through `send` once `statement` planned it, then what it needs next. */
  const run = <T>(statement: AppStatement, send: () => T, hiddenRows: (result: T) => Rows = () => []) => {
    const result = sent(statement, send)
    settle(statement.succeeded(hiddenRows(result)), 'commit')
    return result
  }
  /** After a statement of the app's: the transaction the driver is in, then the queries of ours the statement needs. */
  const session = live.session(db)
  /** The writes read through `iterate()` that ran and haven't ended: outside a transaction, SQLite commits the
   *  statements of the connection once they all ended. */
  let openWrites = 0
  const settle = (followUps: FollowUp[], ended: 'commit' | 'rollback') => {
    session.reconcile(driver.inTransaction() || openWrites > 0, ended)
    for (const followUp of followUps) runFollowUp(followUp)
  }
  /** Plans a statement of the app's, called with `params` through a method that returns rows as `rows`. */
  const plan = (statement: SyncStatement, params: unknown[], rows: RowsKind) => {
    ready()
    const values = valuesOf(statement.text, params)
    const rewrite = values !== undefined && rows !== 'other'
    const planned = live.statementFor(db, statement.text, values ?? [], { rewrite })
    const hidden = hiddenNames(planned)
    return {
      planned,
      /** Sends what was planned, unless it's the app's statement, through our statement's method `name`. */
      sendOurs: (name: string) => {
        const args = planned.values ?? values
        assert(args)
        return callMethod(statement.prepare(planned.text), name, args)
      },
      /** Takes the hidden columns off `list`'s rows. */
      takeHidden: (list: unknown[]) => takeHiddenValues(list, hidden, rows === 'arrays'),
      /** The same, for rows read one at a time (`keepHiddenValues()`). */
      keepHidden: (list: unknown[], kept: Rows | undefined) => keepHiddenValues(list, hidden, rows === 'arrays', kept),
    }
  }
  /** Text of the app's that may hold several statements, run as written with its `params` through `send`. One that holds
   *  both writes and transaction statements runs a statement at a time, as `send` would run them: the change log is
   *  read after each write, before the transaction statements after it. */
  const exec = (text: string, params: unknown[], send: (text: string) => unknown): unknown => {
    ready()
    const steps = params.length === 0 ? live.split(text, 'transaction') : undefined
    if (!steps)
      return run(live.statementFor(db, text, valuesOf(text, params) ?? [], { rewrite: false }), () => send(text))
    let result: unknown
    for (const step of steps) result = exec(step, [], send)
    return result
  }
  /** The app's statement method `name`, which returns rows as `rowsKind()` says when called. */
  const method =
    (statement: SyncStatement, native: (...params: unknown[]) => unknown, name: string, rowsKind: () => RowsKind) =>
    (...params: unknown[]) => {
      const { planned, sendOurs, takeHidden } = plan(statement, params, rowsKind())
      if (planned.text === statement.text) return run(planned, () => native(...params))
      // `get()` returns one row, which may be an array itself.
      const listOf = (result: unknown) => {
        if (name !== 'get' && Array.isArray(result)) return result
        return result === undefined || result === null ? [] : [result]
      }
      return run(
        planned,
        () => sendOurs(name),
        (result) => takeHidden(listOf(result)),
      )
    }
  ready()

  return {
    method,
    /** The app's statement method `iterate`, which runs its statement as its rows are read: a read outside `.live()`
     *  gets the driver's own iterator. A live read is done once its iterator ran out, was closed or failed; its rows
     *  come without their hidden columns. A write runs on its first step, and outside a transaction commits once the
     *  connection's statements all ended: its changes, and those of the statements run meanwhile, count from then.
     *  Closed before its first step, it never runs. */
    iterate(statement: SyncStatement, native: (...params: unknown[]) => Iterator<unknown>, rowsKind: () => RowsKind) {
      return (...params: unknown[]) => {
        const { planned, sendOurs, keepHidden } = plan(statement, params, rowsKind())
        if (planned.effect?.kind === 'read' && planned.effect.unwatched) return run(planned, () => native(...params))
        const rows = sent(planned, () =>
          planned.text === statement.text ? native(...params) : (sendOurs('iterate') as Iterator<unknown>),
        )
        let hiddenRows: Rows | undefined = []
        const row = (row: unknown) => {
          hiddenRows = keepHidden([row], hiddenRows)
        }
        if (planned.effect?.kind !== 'loggedWrite')
          return whenDone(rows, {
            row,
            succeeded: () => settle(planned.succeeded(hiddenRows), 'commit'),
            failed: () => settle(planned.failed(), 'rollback'),
          })
        const close = rows.return?.bind(rows)
        const writeSucceeded = () => {
          openWrites--
          // Its changes join the transaction, which ends with the connection's last statement.
          for (const followUp of planned.succeeded(hiddenRows)) runFollowUp(followUp)
          settle([], 'commit')
        }
        const writeFailed = () => {
          openWrites--
          settle(planned.failed(), 'rollback')
        }
        const watched = whenDone(rows, { row, succeeded: writeSucceeded, failed: writeFailed })
        return onFirstStep(watched, close, () => openWrites++)
      }
    },
    exec,
    /** `db.transaction()`: each transaction function `native` makes, and each of its `behaviors`, runs `BEGIN` (or a
     *  savepoint, inside another) and its end past the statements the capture sees. */
    transactions<Behavior extends string>(
      native: (fn: (...args: unknown[]) => unknown) => TransactionFunction<Behavior>,
      behaviors: readonly Behavior[],
    ): (fn: (...args: unknown[]) => unknown) => TransactionFunction<Behavior> {
      return (fn) => {
        const made = native(fn)
        const wrapped = transaction(made) as TransactionFunction<Behavior>
        const byBehavior: Record<Behavior, unknown> = wrapped
        for (const behavior of behaviors) byBehavior[behavior] = transaction(made[behavior])
        return wrapped
      }
    },
  }

  /** A transaction function that calls `call` on what it's called on, as the driver's own does. */
  function transaction(call: (...args: unknown[]) => unknown) {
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
}

/** Calls the method `name` of `prepared`, a statement of the driver's. */
function callMethod(prepared: object, name: string, args: unknown[]): unknown {
  const method: unknown = Reflect.get(prepared, name)
  assert(typeof method === 'function')
  return Reflect.apply(method, prepared, args)
}

/** `iterator`, telling `stepped` before its first step, which runs its statement: closed before, it closes through
 *  `close` and tells nothing more. */
function onFirstStep<T>(
  iterator: Iterator<T>,
  close: ((value?: unknown) => IteratorResult<T>) | undefined,
  stepped: () => void,
): Iterator<T> {
  let started = false
  const next = iterator.next.bind(iterator)
  const watchedClose = iterator.return?.bind(iterator)
  iterator.next = (...args: [] | [unknown]) => {
    if (!started) {
      started = true
      stepped()
    }
    return next(...args)
  }
  if (watchedClose)
    iterator.return = (value?: unknown) => {
      if (started) return watchedClose(value)
      assert(close)
      return close(value)
    }
  return iterator
}

/** `iterator`, telling `done` of each row it gives, and once, of how it ended: it ran out, was closed or failed. */
function whenDone<T>(
  iterator: Iterator<T>,
  done: { row: (row: T) => void; succeeded: () => void; failed: () => void },
): Iterator<T> {
  let running = true
  const end = (then: () => void) => {
    if (!running) return
    running = false
    then()
  }
  const next = iterator.next.bind(iterator)
  const close = iterator.return?.bind(iterator)
  iterator.next = (...args: [] | [unknown]) => {
    let result: IteratorResult<T>
    try {
      result = next(...args)
    } catch (err) {
      end(done.failed)
      throw err
    }
    if (result.done) end(done.succeeded)
    else done.row(result.value)
    return result
  }
  if (close)
    iterator.return = (value?: unknown) => {
      const result = close(value)
      end(done.succeeded)
      return result
    }
  return iterator
}

/** The values of `text`'s parameters by number, from the app's arguments: an array among them is spread, an object
 *  holds the named ones (`paramValues()`). */
function valuesOf(text: string, params: unknown[]): unknown[] | undefined {
  const anonymous: unknown[] = []
  let named: Record<string, unknown> | undefined
  for (const param of params) {
    if (Array.isArray(param)) anonymous.push(...param)
    else if (param !== null && typeof param === 'object' && Object.getPrototypeOf(param) === Object.prototype)
      named = param as Record<string, unknown>
    else anonymous.push(param)
  }
  return named ? paramValues(text, anonymous, named) : anonymous
}
