export { rewritten }
export type { Target }

import type { LiveDatabase } from '../../../engine/liveDatabase.js'
import type { Sharing } from '../../../engine/liveReads.js'
import type { PostgresJs, Query } from './postgresJs.js'
import type { Known } from './query.js'

/** How the queries of one handler are captured: the database, the client (`clients`) and its pool (`pool`), and the
 *  connection they run on (`undefined`: any connection of the pool, a new one for each statement). `shared`: other
 *  callers' statements may run on it between ours (a pool's connections): a transaction of ours reserves a connection
 *  first. */
type Target = {
  live: LiveDatabase
  sql: Pick<PostgresJs, 'unsafe' | 'reserve'>
  pool: PostgresJs
  client: number
  connection: object | undefined
  shared: boolean
  /** The statements of the client still running, with our queries after them. */
  running: Set<Promise<void>>
}

function rewritten(
  query: Query,
  known: Known,
  { live, pool, connection, client }: { live: LiveDatabase; pool: PostgresJs; connection: object; client?: number },
) {
  const rowsTransformed = pool.options.transform.row.from && !query.untransformed
  // Rows reach the caller other than as the result, or made its own way: can't strip what the statement would add.
  const asWritten = Boolean(
    query.cursorFn || query.forEachFn || query.onlyDescribe || query.streaming || query.ownParsers || rowsTransformed,
  )
  // A client's rows come as its `transform` and `types` make them.
  let rowForm = `postgres.js:${client}:${query.isRaw || 'object'}`
  if (query.untransformed) rowForm += ':untransformed'
  let sharing: Sharing | undefined
  if (!asWritten && client !== undefined) sharing = { rowForm }
  const statement = live.statementFor(connection, known.text, known.values, { rewrite: !asWritten, sharing })
  if (statement.text !== known.text) {
    query.strings = [statement.text]
    query.args = known.args
    query.tagged = false
    if (query.built) query.built = null
  }
  return statement
}
