export { liveKysely }
export type { LiveTables }
// Declaration files name a read's type from the entry it came through.
export type { Live } from '../../live/live.js'
export type { LiveResult } from '../../engine/liveQuery.js'

import type { Kysely } from 'kysely'
import { assertUsage } from '../../util/assert.js'
import { isPostgresClient, livePostgresOf, type PostgresClient } from '../../drivers/postgres/livePostgres.js'
import type { LiveOptions } from '../../engine/liveDatabase.js'
import { withLiveReads, type LiveTables } from './live.js'

/**
 * Lets a read of `db` end with `.live()`: the client fetches it again when a committed write changes what it read.
 * Writes, and reads without `.live()`, run as before. Kysely doesn't expose its pool: pass the one its dialect uses.
 *
 * ```ts
 * export const db = liveKysely(new Kysely<DB>({ dialect: new PostgresDialect({ pool }) }), pool)
 * // in a telefunction
 * return db.selectFrom('todos').selectAll().where('userId', '=', userId).execute().live() // Promise<Live<Todo[]>>
 * ```
 */
function liveKysely<DB>(db: Kysely<DB>, pool: PostgresClient, options: LiveOptions = {}): Kysely<DB & LiveTables> {
  assertUsage(
    isPostgresClient(pool),
    "liveKysely(db, pool) takes the pool its dialect uses: a pg.Pool, a postgres.js `sql` or a PGlite instance. On SQLite, import liveKysely from '@telefunc/live/kysely/sqlite'.",
  )
  livePostgresOf(pool, options)
  return withLiveReads(db)
}
