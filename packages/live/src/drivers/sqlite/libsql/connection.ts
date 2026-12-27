export { LibsqlConnection, inStatement, ours, ownOf, sent }
export type { App, Planned }

import { paramValues } from '../../../dialects/sqlite/tokens.js'
import { readsFirst, runFollowUps, sendOrFail, settleUnavailable } from '../../../engine/followUps.js'
import type { LiveDatabase } from '../../../engine/liveDatabase.js'
import type { AppStatement, FollowUp } from '../../../engine/statement.js'
import { assert } from '../../../util/assert.js'
import { failureOf } from '../errors.js'
import type { Args, BatchStatement, InStatement, ResultSet } from './api.js'
import { answerOf, arraysThrough, type Answer } from './results.js'

/** Asks SQLite what a write that returns no rows of its own answers, which a file's client doesn't tell of one sent with
 *  a `RETURNING` of ours (a server does). As text, so that no `intMode` turns them into what the caller's result doesn't
 *  hold. */
const WRITE_INFO = 'SELECT CAST(changes() AS TEXT), CAST(last_insert_rowid() AS TEXT)'

type App = { sql: string; args: Args }

/** A statement of the app's, as planned; `asksInfo`: `WRITE_INFO` follows it. */
type Planned = { app: App; statement: AppStatement; asksInfo: boolean }

type Send = (statement: InStatement) => Promise<ResultSet>

/** What a client's statements run on, or a transaction's (`target`); `remote`: a server runs them. */
class LibsqlConnection {
  private readonly live: LiveDatabase
  private readonly target: object
  private readonly remote: boolean
  /** Sends a query of ours. */
  private readonly execute: Send
  /** The same, giving its rows as arrays. */
  readonly rows: ReturnType<typeof arraysThrough>

  constructor(live: LiveDatabase, target: object, { remote, execute }: { remote: boolean; execute: Send }) {
    this.live = live
    this.target = target
    this.remote = remote
    this.execute = execute
    this.rows = arraysThrough(execute)
  }

  /** Loads what capturing needs, unless loaded: a statement before may have changed the schema. */
  ready(): Promise<void> {
    return this.live.ready(this.target, this.rows)
  }

  /** Plans a statement of the app's; named parameters (an object) by the number SQLite gives each. */
  plan(app: App): Planned {
    const { sql, args } = app
    const values = Array.isArray(args) ? args : paramValues(sql, [], unprefixed(args))
    const statement = values ? this.live.statementFor(this.target, sql, values) : this.planAsWritten(sql)
    return { app, statement, asksInfo: !this.remote && !statement.returnsRows }
  }

  private planAsWritten(sql: string): AppStatement {
    return this.live.statementFor(this.target, sql, [], { rewrite: false })
  }

  /** Runs `planned`, sent through `send`, with the queries of ours it needs on either side. */
  async run(planned: Planned, send: Send): Promise<ResultSet> {
    const { statement } = planned
    const first = readsFirst(statement)
    if (first) await runFollowUps([first], this.rows)
    const { answer, hiddenRows } = await sendOrFail(statement, () => sent(planned, send, this.execute), failureOf)
    await runFollowUps(statement.succeeded(hiddenRows), this.rows)
    return answer
  }

  /** Runs a text of the app's as written, through `send`: a write in it counts as a change to its whole table. */
  async runAsWritten<T>(sql: string, send: () => Promise<T>): Promise<T> {
    const statement = this.planAsWritten(sql)
    const result = await sendOrFail(statement, send, failureOf)
    settleUnavailable(statement.succeeded([]))
    return result
  }

  /** Runs a text of several statements one by one through `runOne`, or through `runWhole` when it can't be split. */
  async runMultiple(text: string, runOne: Send, runWhole: () => Promise<void>): Promise<void> {
    await this.ready()
    const statements = this.live.split(text, 'independent')
    if (!statements) return await runWhole()
    for (const statement of statements) await runOne(statement)
  }
}

/** Sends `planned` through `send`, then asks what it answers through `execute`. */
async function sent(planned: Planned, send: Send, execute: Send): Promise<Answer> {
  const [own, ...infos] = ownOf(planned)
  assert(own)
  const results = [await send(own)]
  for (const info of infos) results.push(await execute(info))
  return answerOf(planned, results)
}

const PARAM_PREFIX = /^[:@$]/

/** Named parameters as libSQL binds them: by the name without its prefix, the last of a name winning. */
function unprefixed(named: Record<string, unknown>): Record<string, unknown> {
  return Object.fromEntries(Object.entries(named).map(([name, value]) => [name.replace(PARAM_PREFIX, ''), value]))
}

/** What `planned` sends of its own: the app's statement, then what asks SQLite what it answers. */
function ownOf({ app, statement, asksInfo }: Planned): InStatement[] {
  const own: InStatement[] = [{ sql: statement.text, args: statement.values ?? app.args }]
  if (asksInfo) own.push(WRITE_INFO)
  return own
}

/** A query of ours as libSQL takes it. */
function ours({ text, values }: FollowUp): InStatement {
  return { sql: text, args: values }
}

/** A statement as libSQL takes it: text alone, with `args`, or a `[text, args]` pair in a batch. */
function inStatement(statement: BatchStatement, args?: Args): App {
  if (typeof statement === 'string') return { sql: statement, args: args ?? [] }
  if (Array.isArray(statement)) return { sql: statement[0], args: statement[1] ?? [] }
  return { sql: statement.sql, args: statement.args ?? [] }
}
