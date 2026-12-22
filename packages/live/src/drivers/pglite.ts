export { capturePglite, isPglite }
export type { Pglite }

import type { LiveDatabase, AppStatement } from '../engine/liveDatabase.js'
import { runFollowUps, settleUnavailable } from '../engine/followUps.js'
import { copyRows } from '../engine/sharedReads.js'
import { inOneTransaction, runInOrder, sendWithBeforeCommit } from './beforeCommit.js'
import { takeHiddenFields, takeHiddenValues } from './hiddenColumns.js'
import { answered, plannedToSend } from './pgAsync.js'
import { Turns } from './turns.js'

// The parts of PGlite used here, so that `@electric-sql/pglite` stays the app's dependency.
type Results = { rows: unknown[]; fields: { name: string }[]; [key: string]: unknown }
type QueryOptions = { rowMode?: 'array' | 'object'; [key: string]: unknown }
type Executor = {
  query(text: string, params?: unknown[], options?: QueryOptions): Promise<Results>
  exec(text: string, options?: unknown): Promise<Results[]>
}
type Transaction = Executor & { rollback(): Promise<void> }
type TransactionOf = <T>(callback: (tx: Transaction) => Promise<T>) => Promise<T>
type Pglite = Executor & {
  transaction: TransactionOf
  waitReady: Promise<void>
  /** Its database runs: from then on, until `waitReady` resolves, it runs statements of its own. */
  ready: boolean
}
/** A captured database. `transaction`: PGlite's own, which holds the database while a statement and ours run in a
 *  transaction of ours. `turns`: a call through one of its executors starts once the one before it ended. */
type Captured = { connection: Pglite; live: LiveDatabase; transaction: TransactionOf; turns: Turns }

const CAPTURED = Symbol.for('@telefunc/live/captured')

/** `waitReady` tells it apart from the SQLite clients, which have `transaction` and `exec` too. */
function isPglite(client: object): client is Pglite {
  return 'waitReady' in client && 'transaction' in client && 'exec' in client
}

/** Captures every statement of a PGlite database. It has one session, so it is the connection. */
function capturePglite(pglite: Pglite, live: LiveDatabase): void {
  if (CAPTURED in pglite) return
  Object.defineProperty(pglite, CAPTURED, { value: true, configurable: true })
  const transaction: TransactionOf = pglite.transaction.bind(pglite)
  // A transaction holds the database: `pglite.query()` waits for it, its own statements don't.
  const turns = new Turns()
  const captured: Captured = { connection: pglite, live, transaction, turns }
  const ready = captureExecutor(pglite, startingStatements(pglite), captured)
  // PGlite sends its own `BEGIN` and `COMMIT`, past `query()`.
  const session = live.session(pglite)
  pglite.transaction = <T>(callback: (tx: Transaction) => Promise<T>): Promise<T> =>
    turns.take(pglite, () => runTransaction(callback))
  async function runTransaction<T>(callback: (tx: Transaction) => Promise<T>): Promise<T> {
    await ready()
    let commit: AppStatement | undefined
    let result: T
    try {
      result = await transaction(async (tx) => {
        const query = tx.query.bind(tx)
        let rolledBack = false
        session.begin()
        captureExecutor(tx, () => false, captured)
        const rollback = tx.rollback.bind(tx)
        tx.rollback = async () => {
          await rollback()
          rolledBack = true
          session.rollback()
        }
        const result = await callback(tx)
        if (rolledBack) return result
        // PGlite commits once this returns.
        commit = live.statementFor(pglite, 'COMMIT', [])
        await runInOrder(commit.beforeCommit?.queries ?? [], oursThrough(query))
        return result
      })
    } catch (err) {
      if (commit) settleUnavailable(commit.failed())
      else session.rollback()
      throw err
    }
    if (commit) settleUnavailable(commit.succeeded([]))
    return result
  }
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

/** Returns how to load what capturing needs, through `executor`'s own `query()`. `isStarting`: the statement is one
 *  PGlite runs while it starts, sent as it is (ours wait for it to have started). */
function captureExecutor(executor: Executor, isStarting: () => boolean, captured: Captured): () => Promise<void> {
  const { connection, live, transaction, turns } = captured
  const query = executor.query.bind(executor)
  const exec = executor.exec.bind(executor)
  const ready = async () => {
    if (live.isReady()) return
    // A database just created starts first; once its database runs, its `query()` doesn't wait for the rest.
    if (!connection.ready) await connection.waitReady
    await live.ready(connection, async (text) => firstValue(await query(text)))
  }
  /** Queued on the database now: it runs before anything the caller sends next. */
  const arrays = async (text: string, values: unknown[]) =>
    (await query(text, values, ARRAYS)).rows as (string | null)[][]
  executor.query = (text, params = [], options) => {
    if (isStarting()) return query(text, params, options)
    return turns.take(executor, (planned) => runQuery(text, params, options, planned))
  }
  async function runQuery(
    text: string,
    params: unknown[],
    options: QueryOptions | undefined,
    planned: (statement: AppStatement) => void,
  ): Promise<Results> {
    await ready()
    // Other options (parsers, serializers) make rows only this caller can be given.
    const rowForm =
      Object.keys(options ?? {}).every((key) => key === 'rowMode') && `pglite:${options?.rowMode ?? 'object'}`
    const plan = () => {
      const statement = live.statementFor(connection, text, params, { sharing: rowForm ? { rowForm } : undefined })
      planned(statement)
      return statement
    }
    const toSend = await plannedToSend(plan, arrays, ready)
    if (toSend.kind === 'joined') return toSend.result as Results
    const sent = toSend.statement
    const result = await run(sent, () => withBeforeCommit(sent, (send) => send(sent.text, params, options)))
    const hidden = takeHiddenFields(result.fields, sent)
    void runFollowUps(sent.succeeded(takeHiddenValues(result.rows, hidden, options?.rowMode === 'array')), arrays)
    if (!sent.returnsRows) result.rows.length = 0
    answered(sent, result, (r) => {
      const rows = copyRows(r.rows)
      return rows && { ...r, rows }
    })
    return result
  }
  executor.exec = (text, options) => {
    if (isStarting()) return exec(text, options)
    return turns.take(executor, () => runExec(text, options))
  }
  async function runExec(text: string, options: unknown): Promise<Results[]> {
    await ready()
    const steps = live.split(text, 'oneTransaction')
    if (steps)
      return inOneTransaction(live, connection, steps, (step) => runQuery(step, [], options as QueryOptions, () => {}))
    // Several statements, possibly: run as written, and count every write as a change to its whole table.
    const statement = live.statementFor(connection, text, [], { rewrite: false })
    const results = await run(statement, () => exec(text, options))
    settleUnavailable(statement.succeeded([]))
    return results
  }
  /** Sends `statement` through `send` with the queries of ours its commit needs (`AppStatement.beforeCommit`). */
  function withBeforeCommit(
    statement: AppStatement,
    send: (query: Executor['query']) => Promise<Results>,
  ): Promise<Results> {
    if (!statement.beforeCommit?.ownTransaction)
      return sendWithBeforeCommit(statement, () => send(query), oursThrough(query))
    const { queries } = statement.beforeCommit
    return transaction(async (tx) => {
      const txQuery = tx.query.bind(tx)
      const result = await send(txQuery)
      await runInOrder(queries, oursThrough(txQuery))
      return result
    })
  }

  return ready
}

/** Sends a query of ours through `query`: its rows, as arrays of text. */
function oursThrough(query: Executor['query']): (text: string) => Promise<(string | null)[][]> {
  return async (text) => (await query(text, [], ARRAYS)).rows as (string | null)[][]
}

async function run<T>(statement: AppStatement, send: () => Promise<T>): Promise<T> {
  try {
    return await send()
  } catch (err) {
    settleUnavailable(statement.failed())
    throw err
  }
}

function firstValue(result: Results): string {
  return (result.rows[0] as { catalog: string }).catalog
}
