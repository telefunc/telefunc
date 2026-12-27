export { inStatement, ours, ownOf, planOn }
export type { App, Planned }

import type { LiveDatabase } from '../../../engine/liveDatabase.js'
import { paramValues } from '../../../dialects/sqlite/tokens.js'
import type { AppStatement, FollowUp } from '../../../engine/statement.js'
import type { Args, BatchStatement, InStatement } from './api.js'

/** Asks SQLite what a write that returns no rows of its own answers, which a file's client doesn't tell of one sent with
 *  a `RETURNING` of ours (a server does). As text, so that no `intMode` turns them into what the caller's result doesn't
 *  hold. */
const WRITE_INFO = 'SELECT CAST(changes() AS TEXT), CAST(last_insert_rowid() AS TEXT)'

type App = { sql: string; args: Args }

/** A statement of the app's, as planned; `asksInfo`: `WRITE_INFO` follows it. */
type Planned = { app: App; statement: AppStatement; asksInfo: boolean }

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

/** What `planned` sends of its own: the app's statement, then what asks SQLite what it answers. */
function ownOf({ app, statement, asksInfo }: Planned): InStatement[] {
  const own: InStatement[] = [{ sql: statement.text, args: statement.values ?? app.args }]
  if (asksInfo) own.push(WRITE_INFO)
  return own
}

/** A query of ours as libSQL takes it. */
function ours({ text, values }: FollowUp): InStatement {
  return { sql: text, args: values as Args }
}

/** A statement as libSQL takes it: text alone, with `args`, or a `[text, args]` pair in a batch. */
function inStatement(statement: BatchStatement, args?: Args): { sql: string; args: Args } {
  if (typeof statement === 'string') return { sql: statement, args: args ?? [] }
  if (Array.isArray(statement)) return { sql: statement[0], args: statement[1] ?? [] }
  return { sql: statement.sql, args: statement.args ?? [] }
}
