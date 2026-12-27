export { captureLibsql, isLibsql }
export type { Libsql }

import type { Rows } from '../core/vocabulary.js'
import { assert } from '../util/assert.js'
import { readsFirst, runFollowUps, sendOrFail, settleUnavailable } from '../engine/followUps.js'
import type { FollowUp, LiveDatabase, AppStatement } from '../engine/liveDatabase.js'
import { paramValues } from '../dialects/sqlite/dialect.js'
import { batchCommitted, batched, batchFailed, batchRan, batchStopped } from './batch.js'
import { Turns } from './turns.js'

// The parts of `@libsql/client` used here, so that it stays the app's dependency.
type Args = unknown[] | Record<string, unknown>
type InStatement = string | { sql: string; args?: Args }
type BatchStatement = InStatement | [string, Args?]
type Row = Record<string, unknown> & ArrayLike<unknown>
type ResultSet = {
  columns: string[]
  columnTypes: string[]
  rows: Row[]
  rowsAffected: number
  lastInsertRowid: bigint | undefined
}
type Transaction = {
  execute(statement: InStatement, args?: Args): Promise<ResultSet>
  batch(statements: BatchStatement[]): Promise<ResultSet[]>
  executeMultiple(text: string): Promise<void>
  commit(): Promise<void>
  rollback(): Promise<void>
  close(): void
  readonly closed: boolean
}
type Libsql = {
  execute(statement: InStatement, args?: Args): Promise<ResultSet>
  batch(statements: BatchStatement[], mode?: string): Promise<ResultSet[]>
  migrate(statements: InStatement[]): Promise<ResultSet[]>
  transaction(mode?: string): Promise<Transaction>
  executeMultiple(text: string): Promise<void>
  readonly protocol: string
}

/** Asks SQLite what a write that returns no rows of its own answers, which a file's client doesn't tell of one sent with
 *  a `RETURNING` of ours (a server does). As text, so that no `intMode` turns them into what the caller's result doesn't
 *  hold. */
const WRITE_INFO = 'SELECT CAST(changes() AS TEXT), CAST(last_insert_rowid() AS TEXT)'

function isLibsql(client: object): client is Libsql {
  return 'execute' in client && 'executeMultiple' in client && 'migrate' in client && 'protocol' in client
}

/** Whether a server runs its statements, not this process on a file (an embedded replica included). */
function isRemote(client: Libsql): boolean {
  return client.protocol !== 'file'
}

type App = { sql: string; args: Args }

/** A statement of the app's, as planned; `asksInfo`: `WRITE_INFO` follows it. */
type Planned = { app: App; statement: AppStatement; asksInfo: boolean }

/**
 * Captures a libSQL client (`@libsql/client`), on a `file:` URL or a server's. It runs each statement on any connection
 * of its pool, so a connection's own change log can't follow them: a write gives its rows through a `RETURNING` of ours,
 * as on D1, and a query of ours reads its old rows first, in one transaction with it. The client is the connection of
 * statements sent alone and of a `batch()`, which is one transaction; each `transaction()` is one of its own.
 *
 * On a file, the client runs each call at once, on one connection: two never overlap. A write of ours holds its
 * transaction across the queries around it, in which another call's write would find the database locked
 * (`SQLITE_BUSY`): the client's calls take turns, a read letting the next start once it's planned. A server runs each
 * call on a connection of its own: they overlap, and a write goes in one request with the query of ours before it.
 */
function captureLibsql(client: Libsql, live: LiveDatabase): void {
  const remote = isRemote(client)
  const execute = client.execute.bind(client)
  const batch = client.batch.bind(client)
  const migrate = client.migrate.bind(client)
  const transaction = client.transaction.bind(client)
  const executeMultiple = client.executeMultiple.bind(client)
  const ready = readyThrough(live, client, execute)
  const plan = planOn(live, client, remote)
  const session = live.session(client)
  const turns = new Turns()

  type Call<T> = (taken: (statement: AppStatement) => void) => Promise<T>
  const inTurn = <T>(call: Call<T>): Promise<T> => {
    if (remote) return call(() => {})
    return turns.take(client, call)
  }

  client.execute = (statement, args) =>
    inTurn((taken) => executeInTurn(inStatement(statement, args), taken)).catch(throwUnbatched)
  const executeInTurn = async (app: App, taken: (statement: AppStatement) => void) => {
    await ready()
    const planned = plan(app)
    const { statement, asksInfo } = planned
    taken(statement)
    const { first } = statement
    if (first?.kind !== 'reads' && !asksInfo) return await runOn(planned, execute, execute)
    if (remote && first?.kind === 'reads' && first.undoneByFailure) return await runAlone(planned)
    // A write whose old rows, or whose answer, take a query of ours runs with them in a transaction of ours.
    const result = await sendOrFail(statement, async () => {
      const tx = await transaction('write')
      const txExecute = tx.execute.bind(tx)
      try {
        if (first?.kind === 'reads') await runFollowUps([first.query], arraysThrough(txExecute))
        const result = await sent(planned, txExecute).catch(async (err) => {
          // What SQLite kept of a statement that failed (`OR FAIL`) commits, as without a transaction of ours; one
          // that rolled the transaction back (`OR ROLLBACK`) left nothing to commit.
          await tx.commit().catch(() => {})
          throw err
        })
        await tx.commit()
        return result
      } finally {
        tx.close()
      }
    })
    await runFollowUps(statement.succeeded(result.hiddenRows), arraysThrough(execute))
    return result.answer
  }
  /** Runs `planned` with the query of ours it reads first as one batch: one request. */
  const runAlone = async (planned: Planned) => {
    const [answer] = await runBatch([planned], 'write')
    assert(answer)
    return answer
  }

  // A batch is one transaction: told whole once it committed, so that no other statement of the client lands inside it.
  client.batch = (statements, mode) => inTurn(() => batchInTurn(statements, mode))
  const batchInTurn = async (statements: BatchStatement[], mode?: string) => {
    const apps = statements.map((statement) => inStatement(statement))
    await ready()
    return await runBatch(apps.map(plan), mode)
  }
  const runBatch = async (planned: Planned[], mode?: string) => {
    const sending = batched(planned, ours, ownOf)
    let results: ResultSet[]
    try {
      results = await batch(sending.sent, mode)
    } catch (err) {
      batchFailed(session, planned)
      throw withAppIndex(err, (sent) => sending.appIndex[sent])
    }
    return await batchCommitted(session, { ...reading(execute), planned, batch: sending, results })
  }

  // Schema changes, as written: their writes count their whole tables.
  client.migrate = (statements) => inTurn(() => migrateInTurn(statements))
  const migrateInTurn = async (statements: InStatement[]) => {
    await ready()
    const planned = statements.map((statement) => {
      const { sql } = inStatement(statement)
      return { statement: live.statementFor(client, sql, [], { rewrite: false }) }
    })
    let results: ResultSet[]
    try {
      results = await migrate(statements)
    } catch (err) {
      batchFailed(session, planned)
      throw err
    }
    session.begin()
    for (const { statement } of planned) settleUnavailable(statement.succeeded([]))
    session.commit()
    return results
  }

  client.executeMultiple = async (text) => {
    await ready()
    const statements = live.split(text, 'independent')
    if (!statements) {
      await inTurn(() =>
        sendAsWritten(live.statementFor(client, text, [], { rewrite: false }), () => executeMultiple(text)),
      )
      return
    }
    for (const statement of statements) await client.execute(statement)
  }

  // The app's transaction runs as without us once it began.
  client.transaction = (mode) =>
    inTurn(async () => {
      await ready()
      const tx = await transaction(mode)
      captureTransaction(tx, live, remote)
      return tx
    })
}

/** Captures one `transaction()`, from the `BEGIN` it ran on its connection; `remote`: a server's, which each call is a
 *  request to. */
function captureTransaction(tx: Transaction, live: LiveDatabase, remote: boolean): void {
  const execute = tx.execute.bind(tx)
  const batch = tx.batch.bind(tx)
  /** Through `batch()`, as a server's `execute()` goes, which `tx.batch` below replaces. */
  const executeOne = async (statement: InStatement) => {
    const [result] = await batch([statement])
    assert(result)
    return result
  }
  const executeMultiple = tx.executeMultiple.bind(tx)
  const commit = tx.commit.bind(tx)
  const rollback = tx.rollback.bind(tx)
  const close = tx.close.bind(tx)
  // A statement of the transaction may have changed the schema, which `live` then loads again.
  const ready = readyThrough(live, tx, executeOne)
  const plan = planOn(live, tx, remote)
  const session = live.session(tx)
  session.begin()

  /** Runs `app` on the transaction's connection; `send` sends the app's statement itself. */
  const run = async (app: App, send: (statement: InStatement) => Promise<ResultSet>) => {
    await ready()
    return await runOn(plan(app), send, executeOne)
  }
  const runInTurn = async (statements: BatchStatement[]) => {
    const results: ResultSet[] = []
    for (const [index, statement] of statements.entries()) {
      try {
        results.push(await run(inStatement(statement), executeOne))
      } catch (err) {
        throw withAppIndex(err, () => index)
      }
    }
    return results
  }
  /** Runs `statements` in one request. */
  const runAtOnce = async (statements: BatchStatement[]) => {
    const apps = statements.map((statement) => inStatement(statement))
    await ready()
    const planned = apps.map(plan)
    const sending = batched(planned, ours, ownOf)
    let results: ResultSet[]
    try {
      results = await batch(sending.sent)
    } catch (err) {
      const told = withAppIndex(err, (sent) => sending.appIndex[sent])
      batchStopped(planned, isBatchError(told) ? told.statementIndex : undefined)
      throw told
    }
    return await batchRan({ ...reading(executeOne), planned, batch: sending, results })
  }

  tx.batch = remote ? runAtOnce : runInTurn
  tx.execute = async (statement, args) => {
    const app = inStatement(statement, args)
    if (!remote) return await run(app, execute)
    const [result] = await runAtOnce([app])
    assert(result)
    return result
  }
  tx.executeMultiple = async (text) => {
    await ready()
    const statements = live.split(text, 'independent')
    if (!statements) {
      await sendAsWritten(live.statementFor(tx, text, [], { rewrite: false }), () => executeMultiple(text))
      return
    }
    for (const statement of statements) await tx.execute(statement)
  }
  // A server's transaction closes itself as it commits, before what it changed is told.
  let committing = false
  tx.commit = async () => {
    const statement = live.statementFor(tx, 'COMMIT', [])
    committing = true
    try {
      await sendAsWritten(statement, commit)
    } finally {
      committing = false
      if (tx.closed) session.rollback()
    }
  }
  tx.rollback = async () => {
    try {
      await rollback()
    } finally {
      session.rollback()
    }
  }
  tx.close = () => {
    try {
      close()
    } finally {
      if (!committing) session.rollback()
    }
  }
}

/** How to load what capturing needs, through `execute` on `connection`. */
function readyThrough(live: LiveDatabase, connection: object, execute: (statement: InStatement) => Promise<ResultSet>) {
  return () => live.ready(connection, arraysThrough(execute))
}

/** Plans the app's statements on `connection`; named parameters (an object) by the number SQLite gives each. */
function planOn(live: LiveDatabase, connection: object, remote: boolean) {
  return (app: App): Planned => {
    const { sql, args } = app
    const values = Array.isArray(args) ? args : paramValues(sql, [], unprefixed(args))
    const statement = values
      ? live.statementFor(connection, sql, values)
      : live.statementFor(connection, sql, [], { rewrite: false })
    return { app, statement, asksInfo: !remote && !statement.returnsRows }
  }
}

const PARAM_PREFIX = /^[:@$]/

/** Named parameters as libSQL binds them: by the name without its prefix, the last of a name winning. */
function unprefixed(named: Record<string, unknown>): Record<string, unknown> {
  return Object.fromEntries(Object.entries(named).map(([name, value]) => [name.replace(PARAM_PREFIX, ''), value]))
}

/** Runs `planned` on one connection, with the queries of ours it needs on either side: `send` sends the app's
 *  statement, `execute` ours. */
async function runOn(
  planned: Planned,
  send: (statement: InStatement) => Promise<ResultSet>,
  execute: (statement: InStatement) => Promise<ResultSet>,
): Promise<ResultSet> {
  const { statement } = planned
  const first = readsFirst(statement)
  if (first) await runFollowUps([first], arraysThrough(execute))
  const result = await sendOrFail(statement, () => sent(planned, send, execute))
  await runFollowUps(statement.succeeded(result.hiddenRows), arraysThrough(execute))
  return result.answer
}

/** Sends `planned` through `send`, then asks what it answers through `execute`. */
async function sent(
  planned: Planned,
  send: (statement: InStatement) => Promise<ResultSet>,
  execute: (statement: InStatement) => Promise<ResultSet> = send,
): Promise<Answer> {
  const [own, ...infos] = ownOf(planned)
  assert(own)
  const results = [await send(own)]
  for (const info of infos) results.push(await execute(info))
  return answerOf(planned, results)
}

/** What `planned` sends of its own: the app's statement, then what asks SQLite what it answers. */
function ownOf({ app, statement, asksInfo }: Planned): InStatement[] {
  const own: InStatement[] = [{ sql: statement.text, args: statement.values ?? app.args }]
  if (asksInfo) own.push(WRITE_INFO)
  return own
}

async function sendAsWritten(statement: AppStatement, send: () => Promise<void>): Promise<void> {
  await sendOrFail(statement, send)
  settleUnavailable(statement.succeeded([]))
}

/** A query of ours as libSQL takes it. */
function ours({ text, values }: FollowUp): InStatement {
  return { sql: text, args: values as Args }
}

/** A `LibsqlBatchError` tells the index of the statement that failed: the app's, not among the queries of ours. */
function withAppIndex(err: unknown, appIndexOf: (sent: number) => number | undefined): unknown {
  if (isBatchError(err)) err.statementIndex = appIndexOf(err.statementIndex)
  return err
}

type BatchError = Error & Record<'statementIndex' | 'code' | 'extendedCode' | 'rawCode', any>
function isBatchError(err: unknown): err is BatchError {
  return err instanceof Error && 'statementIndex' in err && typeof err.statementIndex === 'number'
}

/** Throws the error of a statement of the app's that a batch of ours sent, as `execute()` throws it: a `LibsqlError`,
 *  whose message a `LibsqlBatchError` starts with the code once more. */
function throwUnbatched(err: unknown): never {
  if (!isBatchError(err)) throw err
  const { message, code, extendedCode, rawCode, cause } = err
  const LibsqlError = Object.getPrototypeOf(err.constructor) as new (...fields: unknown[]) => Error
  throw new LibsqlError(message.replaceAll(`${code}: `, ''), code, extendedCode, rawCode, cause)
}

/** What the app gets, and the values of our hidden columns in each row. */
type Answer = { answer: ResultSet; hiddenRows: Rows }

/** The result of `planned` as the app's statement answers it: without our hidden columns, and without rows for a write
 *  that returns none of its own; `info` is `WRITE_INFO`'s answer. */
function answerOf({ statement }: Planned, [result, info]: ResultSet[]): Answer {
  assert(result)
  const { hiddenColumns, returnsRows } = statement
  if (hiddenColumns === 0 && returnsRows) return { answer: result, hiddenRows: [] }
  const kept = result.columns.length - hiddenColumns
  const hiddenRows = result.rows.map((row) => Array.prototype.slice.call(row, kept) as (string | null)[])
  const ResultSetOf = result.constructor as new (...fields: unknown[]) => ResultSet
  if (!returnsRows) {
    const { rowsAffected, lastInsertRowid } = info ? infoOf(info) : result
    return { answer: new ResultSetOf([], [], [], rowsAffected, lastInsertRowid), hiddenRows }
  }
  const answer = new ResultSetOf(
    result.columns.slice(0, kept),
    result.columnTypes.slice(0, kept),
    result.rows.map((row) => rowOf(row, result.columns, kept)),
    result.rowsAffected,
    result.lastInsertRowid,
  )
  return { answer, hiddenRows }
}

function infoOf({ rows: [counts] }: ResultSet): Pick<ResultSet, 'rowsAffected' | 'lastInsertRowid'> {
  assert(counts)
  return { rowsAffected: Number(counts[0]), lastInsertRowid: BigInt(counts[1] as string) }
}

/** `row`'s first `length` values, as libSQL makes a row: by index, and by column name for the first of each name. */
function rowOf(row: Row, columns: string[], length: number): Row {
  const kept = {} as Row
  Object.defineProperty(kept, 'length', { value: length })
  for (let i = 0; i < length; i++) {
    Object.defineProperty(kept, i, { value: row[i] })
    const column = columns[i]
    assert(column !== undefined)
    if (!Object.hasOwn(kept, column))
      Object.defineProperty(kept, column, { value: row[i], enumerable: true, configurable: true, writable: true })
  }
  return kept
}

/** How a batch's results are read (`Ran`), sending the queries of ours they need next through `execute`. */
function reading(execute: (statement: InStatement) => Promise<ResultSet>) {
  return { rowsOf, decode: answerOf, rows: arraysThrough(execute) }
}

/** Sends queries of ours through `execute`: their rows, as arrays. */
function arraysThrough(
  execute: (statement: InStatement) => Promise<ResultSet>,
): (text: string, values: unknown[]) => Promise<Rows> {
  return async (text, values) => rowsOf(await execute({ sql: text, args: values }))
}

function rowsOf(result: ResultSet): Rows {
  return result.rows.map((row) => Array.from(row) as (string | null)[])
}

/** A statement as libSQL takes it: text alone, with `args`, or a `[text, args]` pair in a batch. */
function inStatement(statement: BatchStatement, args?: Args): { sql: string; args: Args } {
  if (typeof statement === 'string') return { sql: statement, args: args ?? [] }
  if (Array.isArray(statement)) return { sql: statement[0], args: statement[1] ?? [] }
  return { sql: statement.sql, args: statement.args ?? [] }
}
