export { liveKysely }
export type { LiveTables }
// Declaration files name a read's type from the entry it came through.
export type { Live } from '../../live/live.js'
export type { LiveResult } from '../../engine/liveQuery.js'

import type { Kysely } from 'kysely'
import { assertUsage } from '../../util/assert.js'
import { isSqliteClient, liveSqliteOf, type SqliteClient } from '../../drivers/sqlite/liveSqlite.js'
import type { LiveOptions } from '../../engine/liveDatabase.js'
import { withLiveReads, type LiveTables } from './live.js'

/**
 * Lets a read of `db` end with `.live()`: the client fetches it again when a committed write changes what it read.
 * Writes, and reads without `.live()`, run as before. Kysely doesn't expose its database: pass the one its dialect
 * uses.
 *
 * ```ts
 * export const db = liveKysely(new Kysely<DB>({ dialect: new SqliteDialect({ database }) }), database)
 * // in a telefunction
 * return db.selectFrom('todos').selectAll().where('userId', '=', userId).execute().live() // Promise<Live<Todo[]>>
 * ```
 */
function liveKysely<DB>(db: Kysely<DB>, database: SqliteClient, options: LiveOptions = {}): Kysely<DB & LiveTables> {
  assertUsage(
    isSqliteClient(database),
    "liveKysely(db, database) takes the database its dialect uses: a better-sqlite3, bun:sqlite, node:sqlite or D1 database. On Postgres, import liveKysely from '@telefunc/live/kysely/postgres'.",
  )
  liveSqliteOf(database, options)
  return withLiveReads(db)
}
