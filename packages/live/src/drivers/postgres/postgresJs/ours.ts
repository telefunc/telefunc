export { oursOn, asText, withoutHoles, takeOurRow, OURS }

import type { Rows } from '../../../core/vocabulary.js'
import type { PostgresJs, Query, Result } from './postgresJs.js'

/** A query of ours: it runs as written. */
const OURS = Symbol.for('@telefunc/live/ours')

/** Rows with each value as text: `.raw()` ones hold buffers. */
function asText(rows: unknown[][]): Rows {
  return rows.map((row) => row.map(textOrNull))
}

function textOrNull(value: unknown): string | null {
  if (value === null || typeof value === 'string') return value
  return String(value)
}

/** Sends a query of ours on `sql`, a connection of the client `pool` or itself: its rows, as arrays of text. */
function oursOn(
  sql: Pick<PostgresJs, 'unsafe'>,
  pool: PostgresJs,
): (text: string, values?: unknown[]) => Promise<Rows> {
  return async (text, values) => asText(withoutHoles(await ours(sql, pool, text, values)) as unknown[][])
}

// TODO: remove once postgres.js 3 is no longer supported (https://github.com/porsager/postgres/issues/1181).
/** After a statement that failed among its rows, postgres.js 3 gives the next one on its connection a result that
 *  starts with as many holes. */
function withoutHoles(result: Result): Result {
  // A `COPY` gives a stream.
  if (!Array.isArray(result)) return result
  const first = result.findIndex((_, i) => i in result)
  if (first > 0) result.splice(0, first)
  return result
}

function ours(sql: Pick<PostgresJs, 'unsafe'>, pool: PostgresJs, text: string, values: unknown[] = []): Query {
  // The client's `types` and `transform.value` don't apply to raw rows.
  const query = sql.unsafe(text, values).raw()
  Object.defineProperty(query, OURS, { value: true })
  if ('untransformed' in query) query.untransformed = true
  else if (pool.options.transform.row.from) Object.defineProperty(query, 'isRaw', { get: () => (makingOurRow = true) })
  return query
}

/** On postgres.js 3 and 4.0, which give the client's `transform.row` every row: whether the one they make is of a query
 *  of ours. They read the query's `isRaw` to make a row, then transform it at once. */
let makingOurRow = false

/** Whether the row the client's `transform.row` got is of a query of ours. */
function takeOurRow(): boolean {
  const isOurs = makingOurRow
  makingOurRow = false
  return isOurs
}
