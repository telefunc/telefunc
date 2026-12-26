export { liveDrizzle }
export type { LiveDrizzle }
// Declaration files name a read's type from the entry it came through.
export type { Live } from '../live/live.js'

import { assertUsage } from '../util/assert.js'
import { isSqliteClient, liveSqliteOf } from '../drivers/sqlite.js'
import type { LiveOptions } from '../engine/liveDatabase.js'
import type { SqliteDrizzle, WithLiveSqliteSelects } from './drizzle.types.js'
import { withLiveSelects } from './drizzleLive.js'

/** The database `liveDrizzle()` returns: the same, with `.live()` at the end of its select chains. */
type LiveDrizzle<TDb extends SqliteDrizzle> = WithLiveSqliteSelects<
  TDb,
  TDb extends SqliteDrizzle<infer Kind> ? Kind : never,
  TDb extends SqliteDrizzle<any, infer RunResult> ? RunResult : never
>

/**
 * Lets a read of `db` end with `.live()`: the client fetches it again when a committed write changes what it read.
 * Writes, and reads without `.live()`, run as before.
 *
 * ```ts
 * export const db = liveDrizzle(drizzle({ client: new Database('app.db') }))
 * // in a telefunction
 * return db.select().from(todos).where(eq(todos.userId, userId)).live() // Promise<Live<Todo[]>>
 * ```
 */
function liveDrizzle<TDb extends SqliteDrizzle>(db: TDb, options?: LiveOptions): LiveDrizzle<TDb>
function liveDrizzle(db: SqliteDrizzle, options: LiveOptions = {}): object {
  assertUsage(
    isSqliteClient(db.$client),
    "liveDrizzle() takes a Drizzle database on better-sqlite3, bun:sqlite, local libSQL or D1, e.g. liveDrizzle(drizzle({ client: new Database('app.db') })). On Postgres, import liveDrizzle from '@telefunc/live/drizzle/postgres'.",
  )
  liveSqliteOf(db.$client, options)
  withLiveSelects(db)
  return db
}
