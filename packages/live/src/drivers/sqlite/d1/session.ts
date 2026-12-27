export { arraysThrough, CapturedSession }

import type { Rows } from '../../../core/vocabulary.js'
import { readsFirst, runFollowUps, sendOrFail, settleUnavailable } from '../../../engine/followUps.js'
import type { LiveDatabase } from '../../../engine/liveDatabase.js'
import type { AppStatement, FollowUp, Positional, Statement } from '../../../engine/statement.js'
import { assert, assertUsage } from '../../../util/assert.js'
import { hiddenNames, takeHiddenValues } from '../../hiddenColumns.js'
import type { D1, D1Result, D1Session, D1Statement } from './api.js'
import { failureOf } from './errors.js'

/** A D1 database, or a session of it: what sends statements to it. */
class CapturedSession {
  private readonly session: D1Session
  private readonly db: D1
  private readonly live: LiveDatabase
  /** Loads what capturing needs, before each statement. */
  private readonly ready: () => Promise<void>
  /** Its own methods, as D1 made them. */
  private readonly prepare: D1Session['prepare']
  private readonly batch: D1Session['batch']
  private readonly arrays: (text: string, values: unknown[]) => Promise<Rows>

  constructor(session: D1Session, db: D1, live: LiveDatabase, ready: () => Promise<void>) {
    this.session = session
    this.db = db
    this.live = live
    this.ready = ready
    this.prepare = session.prepare.bind(session)
    this.batch = session.batch.bind(session)
    this.arrays = arraysThrough(this.prepare)
  }

  capture(): void {
    this.session.prepare = (text) => new CapturedStatement(this, text, [])
    this.session.batch = (statements) => this.runBatch(statements)
  }

  /** Runs `text` through `all()`; the caller's rows are objects. */
  async all(text: string, values: unknown[]): Promise<D1Result> {
    await this.ready()
    const planned = this.live.statementFor(this.db, text, values)
    const result = await sendOrFail(planned, () => this.sendAll(planned, values), failureOf)
    const { answer, followUps } = toldResult(planned, result)
    await runFollowUps(followUps, this.arrays)
    return answer
  }

  /** Runs `text` through `raw()`; the caller's rows are arrays, after its columns' names if asked for (`columnNames`). */
  async raw(text: string, values: unknown[], columnNames: boolean): Promise<unknown[][]> {
    await this.ready()
    const planned = this.live.statementFor(this.db, text, values)
    const { answer, names: named } = await sendOrFail(planned, () => this.sendRaw(planned, values), failureOf)
    const [returned = [], ...rows] = answer
    const hiddenRows = takeHiddenValues(rows, hiddenNames(planned), true)
    await runFollowUps(planned.succeeded(hiddenRows), this.arrays)
    let kept = rows
    if (!planned.returnsRows) kept = []
    if (!columnNames) return kept
    // Rows that came as objects came without names: SQLite's, from a query of ours reading no rows.
    if (!named) return [returned.slice(0, returned.length - planned.hiddenColumns), ...kept]
    const [names = []] = await this.ours(named).raw({ columnNames: true })
    return [names, ...kept]
  }

  /** A batch is one transaction: told whole once it committed, so that no other request's statement lands inside it. */
  private async runBatch(statements: D1Statement[]): Promise<D1Result[]> {
    await this.ready()
    const planned = statements.map((app) => {
      assertUsage(
        app instanceof CapturedStatement,
        'Prepare the statements of a D1 `batch()` with the D1 database you gave `liveDrizzle()` or `liveKysely()`.',
      )
      return { app, statement: this.live.statementFor(this.db, app.text, app.values) }
    })
    // Each right after the query of ours it reads first.
    const sent = planned.flatMap(({ app, statement }) => {
      const query = readsFirst(statement)
      const own = this.planned(statement, app.values)
      if (!query) return [own]
      return [this.ours(query), own]
    })
    const database = this.live.session(this.db)
    let results: D1Result[]
    try {
      results = await this.batch(sent)
    } catch (err) {
      const failure = failureOf(err)
      database.begin()
      for (const { statement } of planned) settleUnavailable(statement.failed(failure))
      // Rolled back whole, unless no answer came.
      if (failure === 'unanswered') database.commit()
      else database.rollback()
      throw err
    }
    const answers: D1Result[] = []
    const next: FollowUp[] = []
    const remaining = results.values()
    database.begin()
    for (const { statement } of planned) {
      readsFirst(statement)?.done(rowsOf(nextOf(remaining)))
      const { answer, followUps } = toldResult(statement, nextOf(remaining))
      answers.push(answer)
      next.push(...followUps)
    }
    database.commit()
    await runFollowUps(next, this.arrays)
    return answers
  }

  /** Sends `planned` through `all()`. A query of ours it reads first goes in one `batch()` with it: a transaction. */
  private async sendAll(planned: AppStatement, values: unknown[]): Promise<D1Result> {
    const query = readsFirst(planned)
    if (!query) return await this.planned(planned, values).all()
    return await this.sendAfter(query, this.planned(planned, values))
  }

  /** Sends `planned` through `raw()`: its column names, then its rows as arrays. A query of ours it reads first goes in
   *  one `batch()` with it, whose rows come as objects: a statement returning rows of its own is then sent with its
   *  columns aliased by position, which rebuild the arrays, and comes back without names (`names` reads them). */
  private async sendRaw(
    planned: AppStatement,
    values: unknown[],
  ): Promise<{ answer: unknown[][]; names?: Positional['names'] }> {
    const { first } = planned
    let positional: Positional | undefined
    if (first?.kind === 'reads' && planned.returnsRows) positional = first.positional?.()
    // Its own columns can't be cut into their items: sent alone, it reads nothing first.
    if (first?.kind !== 'reads' || (planned.returnsRows && !positional))
      return { answer: await this.planned(planned, values).raw({ columnNames: true }) }
    const statement = this.ours(positional ?? sentAs(planned, values))
    const { results } = await this.sendAfter(first.query, statement)
    const hidden = hiddenNames(planned)
    const keys = [...(positional?.keys ?? []), ...hidden]
    const rows = results.map((row) => keys.map((key) => (row as Record<string, unknown>)[key]))
    return { answer: [hidden, ...rows], names: positional?.names }
  }

  /** Sends `statement` right after `query`, one of ours. */
  private async sendAfter(query: FollowUp, statement: D1Statement): Promise<D1Result> {
    const [first, result] = await this.batch([this.ours(query), statement])
    assert(first)
    assert(result)
    query.done(rowsOf(first))
    return result
  }

  private ours({ text, values }: { text: string; values: unknown[] }): D1Statement {
    return this.prepare(text).bind(...values)
  }

  private planned(planned: AppStatement, values: unknown[]): D1Statement {
    return this.ours(sentAs(planned, values))
  }
}

/** A statement of the app's, with the values it bound. */
class CapturedStatement implements D1Statement {
  readonly text: string
  readonly values: unknown[]
  private readonly session: CapturedSession

  constructor(session: CapturedSession, text: string, values: unknown[]) {
    this.session = session
    this.text = text
    this.values = values
  }

  bind(...values: unknown[]): D1Statement {
    return new CapturedStatement(this.session, this.text, values)
  }

  all(): Promise<D1Result> {
    return this.session.all(this.text, this.values)
  }

  run(): Promise<D1Result> {
    return this.all()
  }

  async first(column?: string): Promise<unknown> {
    const row = ((await this.all()).results[0] ?? null) as Record<string, unknown> | null
    if (row === null || column === undefined) return row
    // D1's own error.
    if (!(column in row)) throw new Error(`D1_COLUMN_NOTFOUND: Column not found (${column})`)
    return row[column]
  }

  raw(options?: { columnNames?: boolean }): Promise<unknown[][]> {
    return this.session.raw(this.text, this.values, options?.columnNames === true)
  }
}

/** What is sent for `planned`: our text, with the values it takes. */
function sentAs(planned: AppStatement, values: unknown[]): Statement {
  return { text: planned.text, values: planned.values ?? values }
}

/** Tells `statement` its `result`: what the caller gets of it, and the queries of ours the statement needs next. */
function toldResult(statement: AppStatement, result: D1Result): { answer: D1Result; followUps: FollowUp[] } {
  const hiddenRows = takeHiddenValues(result.results, hiddenNames(statement), false)
  const followUps = statement.succeeded(hiddenRows)
  if (statement.returnsRows) return { answer: result, followUps }
  return { answer: { ...result, results: [] }, followUps }
}

function nextOf(results: Iterator<D1Result>): D1Result {
  const { value } = results.next()
  assert(value)
  return value
}

/** Sends queries of ours prepared through `prepare`: their rows, as arrays. */
function arraysThrough(prepare: D1Session['prepare']): (text: string, values: unknown[]) => Promise<Rows> {
  return async (text, values) =>
    (await prepare(text)
      .bind(...values)
      .raw()) as Rows
}

/** A result's rows as arrays of their values (a query of ours names each of its columns once). */
function rowsOf(result: D1Result): Rows {
  return result.results.map((row) => Object.values(row as object))
}
