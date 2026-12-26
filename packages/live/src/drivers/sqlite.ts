export { liveSqliteOf, isSqliteClient }
export type { SqliteClient }

import { D1_ENGINE, LOGGED_SQLITE_ENGINE, RETURNING_SQLITE_ENGINE } from '../dialects/sqlite/engine.js'
import type { LiveDatabase, LiveOptions } from '../engine/liveDatabase.js'
import { captureBetterSqlite3, isBetterSqlite3, type BetterSqlite3 } from './betterSqlite3.js'
import { captureBunSqlite, isBunSqlite, type BunSqlite } from './bunSqlite.js'
import { captureD1, isD1, type D1 } from './d1.js'
import { driver, isClientOf, liveDatabaseOf } from './database.js'
import { captureLibsql, isLibsql, type Libsql } from './libsql.js'

/** What an ORM sends its SQL through on SQLite: a better-sqlite3 or bun:sqlite database, a local libSQL client, a D1
 *  binding. */
type SqliteClient = BetterSqlite3 | BunSqlite | Libsql | D1

/** The kinds of SQLite clients, each told apart from those before it. */
const DRIVERS = [
  driver({ is: isBetterSqlite3, capture: captureBetterSqlite3, engine: LOGGED_SQLITE_ENGINE }),
  driver({ is: isBunSqlite, capture: captureBunSqlite, engine: LOGGED_SQLITE_ENGINE }),
  driver({ is: isD1, capture: captureD1, engine: D1_ENGINE }),
  driver({ is: isLibsql, capture: captureLibsql, engine: RETURNING_SQLITE_ENGINE }),
]

/** The live database of `client` (`liveDatabaseOf()`). */
function liveSqliteOf(client: SqliteClient, options: LiveOptions): LiveDatabase {
  return liveDatabaseOf(client, DRIVERS, options)
}

function isSqliteClient(value: unknown): value is SqliteClient {
  return isClientOf(value, DRIVERS)
}
