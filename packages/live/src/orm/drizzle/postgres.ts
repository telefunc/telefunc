export { liveDrizzle }
export type { LiveDrizzle }
// Declaration files name a read's types from the entry it came through.
export type { Live } from '../../live/live.js'
export type { LiveSelect } from './types.js'

import { assertUsage } from '../../util/assert.js'
import { isPostgresClient, livePostgresOf } from '../../drivers/postgres/livePostgres.js'
import type { LiveOptions } from '../../engine/liveDatabase.js'
import type { PostgresDrizzle, WithLiveReads } from './types.js'
import { addLive, withLiveReads } from './live.js'

/** The database `liveDrizzle()` returns: the same, with `.live()` at the end of its reads. */
type LiveDrizzle<TDb extends PostgresDrizzle> = WithLiveReads<TDb>

/**
 * Lets a read of `db` end with `.live()`: the client fetches it again when a committed write changes what it read.
 * Writes, and reads without `.live()`, run as before.
 *
 * ```ts
 * export const db = liveDrizzle(drizzle({ client: pool }))
 * // in a telefunction
 * return db.select().from(todos).where(eq(todos.userId, userId)).live() // Promise<Live<Todo[]>>
 * ```
 */
function liveDrizzle<TDb extends PostgresDrizzle>(db: TDb, options?: LiveOptions): LiveDrizzle<TDb>
function liveDrizzle(db: PostgresDrizzle, options: LiveOptions = {}): object {
  assertUsage(
    isPostgresClient(db.$client),
    "liveDrizzle() takes a Drizzle database on node-postgres, postgres.js or PGlite, e.g. liveDrizzle(drizzle({ client: pool })). On SQLite, import liveDrizzle from '@telefunc/live/drizzle/sqlite'.",
  )
  livePostgresOf(db.$client, options)
  withLiveReads(db)
  addLive(db.execute('SELECT 1'), rowsOf)
  return db
}

/** The rows `execute()` gives: postgres.js's own array, or the `rows` of a node-postgres or PGlite result. */
function rowsOf(result: unknown): unknown {
  if (Array.isArray(result)) return result
  return (result as { rows: unknown[] }).rows
}
