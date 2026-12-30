export { capturePglite, isPglite }
export type { Pglite }

import type { Rows } from '../../core/vocabulary.js'
import type { LiveDatabase } from '../../engine/liveDatabase.js'
import { runFollowUps, sendOrFail, settleUnavailable } from '../../engine/followUps.js'
import type { Sharing } from '../../engine/liveReads.js'
import { copyRows } from '../../engine/sharedReads.js'
import type { AppStatement } from '../../engine/statement.js'
import { takeHiddenFields, takeHiddenValues } from '../hiddenColumns.js'
import { Turns } from '../turns.js'
import { inOneTransaction, runInOrder, sendWithBeforeCommit } from './beforeCommit.js'
import { failureOf } from './errors.js'
import { answered, plannedToSend, sendUpToDate } from './pgAsync.js'

// The parts of PGlite used here, so that `@electric-sql/pglite` stays the app's dependency.
type Results = { rows: unknown[]; fields: { name: string }[]; [key: string]: unknown }
type QueryOptions = { rowMode?: 'array' | 'object'; [key: string]: unknown }
type Executor = {
  query(text: string, params?: unknown[], options?: QueryOptions): Promise<Results>
  exec(text: string, options?: unknown): Promise<Results[]>
  sql(strings: TemplateStringsArray, ...params: unknown[]): Promise<Results>
}
type Transaction = Executor & { rollback(): Promise<void> }
type TransactionOf = <T>(callback: (tx: Transaction) => Promise<T>) => Promise<T>
type Pglite = Executor & {
  transaction: TransactionOf
  waitReady: Promise<void>
  /** Its database runs: from then on, until `waitReady` resolves, it runs statements of its own. */
  ready: boolean
}
/** `waitReady` tells it apart from the SQLite clients, which have `transaction` and `exec` too. */
function isPglite(client: object): client is Pglite {
  return 'waitReady' in client && 'transaction' in client && 'exec' in client
}

/** Captures every statement of a PGlite database. It has one session, so it is the connection. */
function capturePglite(pglite: Pglite, live: LiveDatabase): void {
  const captured = new CapturedDatabase(pglite, live)
  const own = captured.capture(pglite, startingStatements(pglite))
  pglite.transaction = (callback) => captured.runTransaction(callback, own)
}

const ARRAYS: QueryOptions = { rowMode: 'array' }

/** Whether a statement is one PGlite runs while it starts, through `query()` and `exec()` like the app's. */
function startingStatements(pglite: Pglite): () => boolean {
  // Decided now: a database that already started runs none, though `waitReady` tells so only a microtask later.
  if (pglite.ready) return () => false
  let starting = true
  const observeReady = async () => {
    try {
      await pglite.waitReady
      starting = false
    } catch {
      // It didn't start: `pglite.ready` stays false, so no statement counts as starting.
    }
  }
  void observeReady()
  return () => starting && pglite.ready
}

class CapturedDatabase {
  readonly pglite: Pglite
  readonly live: LiveDatabase
  /** PGlite's own, which holds the database while a statement and ours run in a transaction of ours: `pglite.query()`
   *  waits for it, its own statements don't. */
  readonly transaction: TransactionOf
  /** A call through one of its executors starts once the one before it ended. */
  readonly turns = new Turns()

  constructor(pglite: Pglite, live: LiveDatabase) {
    this.pglite = pglite
    this.live = live
    this.transaction = pglite.transaction.bind(pglite)
  }

  /** Captures the statements sent through `executor`: the database, or a transaction. */
  capture(executor: Executor, isStarting: () => boolean): CapturedExecutor {
    const own = new CapturedExecutor(executor, this)
    const { query, exec } = own
    executor.query = (text, params = [], options) => {
      if (isStarting()) return query(text, params, options)
      return this.turns.take(executor, (planned) => own.runQuery(text, params, options, planned))
    }
    executor.exec = (text, options) => {
      if (isStarting()) return exec(text, options)
      return this.turns.take(executor, () => own.runExec(text, options))
    }
    return own
  }

  /** `pglite.transaction()`: PGlite sends its own `BEGIN` and `COMMIT`, past `query()`. */
  runTransaction<T>(callback: (tx: Transaction) => Promise<T>, own: CapturedExecutor): Promise<T> {
    return this.turns.take(this.pglite, async () => {
      await own.ready()
      const session = this.live.session(this.pglite)
      let commit: AppStatement | undefined
      let result: T
      try {
        result = await this.transaction(async (tx) => {
          const rollback = tx.rollback.bind(tx)
          let rolledBack = false
          session.begin()
          const { query } = this.capture(tx, () => false)
          // PGlite's own runs through `query()`, a transaction's past it.
          tx.sql = this.pglite.sql.bind(tx)
          tx.rollback = async () => {
            await rollback()
            rolledBack = true
            session.rollback()
          }
          const result = await callback(tx)
          if (rolledBack) return result
          // PGlite commits once this returns.
          commit = this.live.statementFor(this.pglite, 'COMMIT', [])
          await runInOrder(commit.beforeCommit?.queries ?? [], oursThrough(query))
          return result
        })
      } catch (err) {
        if (commit) settleUnavailable(commit.failed(failureOf(err)))
        else session.rollback()
        throw err
      }
      if (commit) settleUnavailable(commit.succeeded([]))
      return result
    })
  }
}

/** What sends statements to a captured database: itself, or a transaction. */
class CapturedExecutor {
  /** Its own methods, as PGlite made them. */
  readonly query: Executor['query']
  readonly exec: Executor['exec']
  private readonly database: CapturedDatabase

  constructor(executor: Executor, database: CapturedDatabase) {
    this.query = executor.query.bind(executor)
    this.exec = executor.exec.bind(executor)
    this.database = database
  }

  /** Loads what capturing needs, unless loaded. */
  readonly ready = async (): Promise<void> => {
    const { pglite, live } = this.database
    if (live.isReady()) return
    // A database just created starts first; once its database runs, its `query()` doesn't wait for the rest.
    if (!pglite.ready) await pglite.waitReady
    await live.ready(pglite, this.arrays)
  }

  /** Queued on the database now: it runs before anything the caller sends next. */
  private readonly arrays = async (text: string, values: unknown[]) =>
    (await this.query(text, values, ARRAYS)).rows as Rows

  async runQuery(
    text: string,
    params: unknown[],
    options: QueryOptions | undefined,
    planned: (statement: AppStatement) => void,
  ): Promise<Results> {
    await this.ready()
    const { pglite, live } = this.database
    // Other options (parsers, serializers) make rows only this caller can be given.
    const isShareable = Object.keys(options ?? {}).every((key) => key === 'rowMode')
    let sharing: Sharing | undefined
    if (isShareable) sharing = { rowForm: `pglite:${options?.rowMode ?? 'object'}` }
    const plan = () => {
      const statement = live.statementFor(pglite, text, params, { sharing })
      planned(statement)
      return statement
    }
    return sendUpToDate(async (sending) => {
      const toSend = await plannedToSend(plan, this.arrays, this.ready)
      if (toSend.kind === 'joined') return toSend.result as Results
      sending(toSend.statement)
      return this.runPlanned(toSend.statement, params, options)
    })
  }

  private async runPlanned(sent: AppStatement, params: unknown[], options: QueryOptions | undefined): Promise<Results> {
    const result = await sendOrFail(
      sent,
      () => this.send(sent, (query) => query(sent.text, params, options)),
      failureOf,
    )
    const hidden = takeHiddenFields(result.fields, sent)
    void runFollowUps(sent.succeeded(takeHiddenValues(result.rows, hidden, options?.rowMode === 'array')), this.arrays)
    if (!sent.returnsRows) result.rows.length = 0
    answered(sent, result, (r) => {
      const rows = copyRows(r.rows)
      return rows && { ...r, rows }
    })
    return result
  }

  async runExec(text: string, options: unknown): Promise<Results[]> {
    await this.ready()
    const { pglite, live } = this.database
    const steps = live.stepsOn(pglite, text)
    if (steps)
      return inOneTransaction(live, pglite, steps, (step) => this.runQuery(step, [], options as QueryOptions, () => {}))
    // Several statements, possibly: run as written, and count every write as a change to its whole table.
    const statement = live.statementFor(pglite, text, [], { rewrite: false })
    const results = await sendOrFail(statement, () => this.exec(text, options), failureOf)
    settleUnavailable(statement.succeeded([]))
    return results
  }

  /** Sends `statement` through `send` with the queries of ours its commit needs (`AppStatement.beforeCommit`). */
  private send(statement: AppStatement, send: (query: Executor['query']) => Promise<Results>): Promise<Results> {
    if (!statement.beforeCommit?.ownTransaction)
      return sendWithBeforeCommit(statement, () => send(this.query), oursThrough(this.query))
    const { queries } = statement.beforeCommit
    return this.database.transaction(async (tx) => {
      const query = tx.query.bind(tx)
      const result = await send(query)
      await runInOrder(queries, oursThrough(query))
      return result
    })
  }
}

/** Sends a query of ours through `query`: its rows, as arrays of text. */
function oursThrough(query: Executor['query']): (text: string) => Promise<Rows> {
  return async (text) => (await query(text, [], ARRAYS)).rows as Rows
}
