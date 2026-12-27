export { captureD1, isD1 }
export type { D1 }

import type { Rows } from '../../core/vocabulary.js'
import { assert, assertUsage } from '../../util/assert.js'
import { readsFirst, runFollowUps, sendOrFail, settleUnavailable } from '../../engine/followUps.js'
import type { FollowUp, LiveDatabase, AppStatement, Positional } from '../../engine/liveDatabase.js'
import { joinDatabaseOf } from '../database.js'
import { batchCommitted, batched, batchFailed } from './batch.js'
import { hiddenNames, takeHiddenValues } from '../hiddenColumns.js'

// The parts of a D1 binding used here, so that `@cloudflare/workers-types` stays the app's dependency.
type D1Result = { results: unknown[] }
type D1Statement = {
  bind(...values: unknown[]): D1Statement
  first(column?: string): Promise<unknown>
  all(): Promise<D1Result>
  run(): Promise<D1Result>
  raw(options?: { columnNames?: boolean }): Promise<unknown[][]>
}
type Prepare = (text: string) => D1Statement
type D1Session = {
  prepare: Prepare
  batch(statements: D1Statement[]): Promise<D1Result[]>
}
type D1 = D1Session & {
  exec(text: string): Promise<unknown>
  withSession?(...args: unknown[]): D1Session
}

function isD1(client: object): client is D1 {
  return 'prepare' in client && 'batch' in client && 'exec' in client && !('transaction' in client)
}

/** Captures every statement of a D1 database. D1 runs each statement, and each `batch()`, as a transaction of its
 *  own, whichever request sends it: the database is the connection. Sent without a session, it runs on the primary; a
 *  session's reads may run on a replica, which may lack a change already told: a live read through one goes to the
 *  primary. */
function captureD1(db: D1, live: LiveDatabase): void {
  const exec = db.exec.bind(db)
  const primary = db.prepare.bind(db)
  const ready = captureSession(db, db, live, primary)
  db.exec = async (text) => {
    await ready()
    // Several statements, possibly: run as written, and count every write as a change to its whole table.
    const statement = live.statementFor(db, text, [], { rewrite: false })
    const result = await sendOrFail(statement, () => exec(text))
    settleUnavailable(statement.succeeded([]))
    return result
  }
  const withSession = db.withSession?.bind(db)
  if (withSession)
    db.withSession = (...args) => {
      const session = withSession(...args)
      captureSession(session, db, live, primary)
      joinDatabaseOf(session, db)
      return session
    }
}

/** What a statement of ours was prepared with: the app's text and values. */
type Prepared = { text: string; values: unknown[] }

/** Captures `session`'s `prepare()` and `batch()`; returns how to load what capturing needs. `primary`: `db`'s own
 *  `prepare()`. */
function captureSession(session: D1Session, db: D1, live: LiveDatabase, primary: Prepare): () => Promise<void> {
  const prepare = session.prepare.bind(session)
  const batch = session.batch.bind(session)
  const prepared = new WeakMap<D1Statement, Prepared>()
  const database = live.session(db)
  const ready = () => live.ready(db, arraysThrough(primary))
  const ours = ({ text, values }: FollowUp) => prepare(text).bind(...values)
  /** What prepares `planned`, and the queries of ours that follow it. */
  const preparing = ({ effect }: AppStatement) => {
    if (effect?.kind === 'read' && !effect.unwatched) return primary
    return prepare
  }
  /** The statement `planned` as sent: our text, with the values it takes. */
  const sent = (planned: AppStatement, values: unknown[]) =>
    preparing(planned)(planned.text).bind(...(planned.values ?? values))
  const followUp = (planned: AppStatement, queries: FollowUp[]) =>
    runFollowUps(queries, arraysThrough(preparing(planned)))
  /** Runs `planned` through `raw()`: its column names, then its rows as arrays. A query of ours it reads first goes in
   *  one `batch()` with it, whose rows come as objects: a statement returning rows of its own is then sent with its
   *  columns aliased by position, which rebuild the arrays, and comes back without names (`names` reads them). */
  const rawRows = async (
    planned: AppStatement,
    values: unknown[],
  ): Promise<{ rows: unknown[][]; names?: Positional['names'] }> => {
    const { first: before } = planned
    const positional = before?.kind === 'reads' && planned.returnsRows ? before.positional?.() : undefined
    // Its own columns can't be cut into their items: sent alone, it reads nothing first.
    if (before?.kind !== 'reads' || (planned.returnsRows && !positional))
      return { rows: await sent(planned, values).raw({ columnNames: true }) }
    const statement = positional ? prepare(positional.text).bind(...positional.values) : sent(planned, values)
    const [first, result] = await batch([ours(before.query), statement])
    assert(first)
    assert(result)
    before.query.done(rowsOf(first))
    const keys = [...(positional?.keys ?? []), ...hiddenNames(planned)]
    const rows = result.results.map((row) => keys.map((key) => (row as Record<string, unknown>)[key]))
    return { rows: [hiddenNames(planned), ...rows], ...(positional?.names && { names: positional.names }) }
  }
  /** Runs `text` as `live` plans it, through `all()`; the caller's rows are objects. A query of ours it reads first
   *  goes in one `batch()` with it: a transaction. */
  const all = async (text: string, values: unknown[]): Promise<D1Result> => {
    await ready()
    const planned = live.statementFor(db, text, values)
    const result = await sendOrFail(planned, async () => {
      const query = readsFirst(planned)
      if (!query) return await sent(planned, values).all()
      const [first, result] = await batch([ours(query), sent(planned, values)])
      assert(first)
      assert(result)
      query.done(rowsOf(first))
      return result
    })
    const hidden = hiddenNames(planned)
    const hiddenRows = takeHiddenValues(result.results, hidden, false)
    await followUp(planned, planned.succeeded(hiddenRows))
    return planned.returnsRows ? result : { ...result, results: [] }
  }
  const statementOf = (text: string, values: unknown[]): D1Statement => {
    const statement: D1Statement = {
      bind: (...bound) => statementOf(text, bound),
      all: () => all(text, values),
      run: () => all(text, values),
      first: async (column) => {
        const row = ((await all(text, values)).results[0] ?? null) as Record<string, unknown> | null
        if (row === null || column === undefined) return row
        // D1's own error.
        if (!(column in row)) throw new Error(`D1_COLUMN_NOTFOUND: Column not found (${column})`)
        return row[column]
      },
      raw: async (options) => {
        await ready()
        const planned = live.statementFor(db, text, values)
        const { rows: answer, names: named } = await sendOrFail(planned, () => rawRows(planned, values))
        const [returned = [], ...rows] = answer
        const hiddenRows = takeHiddenValues(rows, hiddenNames(planned), true)
        await followUp(planned, planned.succeeded(hiddenRows))
        const kept = planned.returnsRows ? rows : []
        if (!options?.columnNames) return kept
        // Rows that came as objects came without names: SQLite's, from a query of ours reading no rows.
        if (!named) return [returned.slice(0, returned.length - planned.hiddenColumns), ...kept]
        const [names = []] = await prepare(named.text)
          .bind(...named.values)
          .raw({ columnNames: true })
        return [names, ...kept]
      },
    }
    prepared.set(statement, { text, values })
    return statement
  }
  session.prepare = (text) => statementOf(text, [])

  // A batch is one transaction: told whole once it committed, so that no other request's statement lands inside it.
  session.batch = async (statements) => {
    await ready()
    const planned = statements.map((statement) => {
      const app = prepared.get(statement)
      assertUsage(app, 'Prepare the statements of a D1 batch() with the database live() wraps.')
      return { app, statement: live.statementFor(db, app.text, app.values) }
    })
    const sending = batched(planned, ours, ({ app, statement }) => [sent(statement, app.values)])
    let results: D1Result[]
    try {
      results = await batch(sending.sent)
    } catch (err) {
      batchFailed(database, planned)
      throw err
    }
    return await batchCommitted(database, {
      planned,
      batch: sending,
      results,
      rowsOf,
      decode: ({ statement }, [result]) => {
        assert(result)
        const hiddenRows = takeHiddenValues(result.results, hiddenNames(statement), false)
        return { answer: statement.returnsRows ? result : { ...result, results: [] }, hiddenRows }
      },
      rows: arraysThrough(prepare),
    })
  }
  return ready
}

/** Sends queries of ours prepared through `prepare`: their rows, as arrays. */
function arraysThrough(prepare: Prepare): (text: string, values: unknown[]) => Promise<Rows> {
  return async (text, values) =>
    (await prepare(text)
      .bind(...values)
      .raw()) as Rows
}

/** A result's rows as arrays of their values (a query of ours names each of its columns once). */
function rowsOf(result: D1Result): Rows {
  return result.results.map((row) => Object.values(row as object))
}
