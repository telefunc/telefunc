export { LOGGED_SQLITE_ENGINE, RETURNING_SQLITE_ENGINE, LIBSQL_SERVER_ENGINE, D1_ENGINE }

import type { Engine } from '../../engine/engine.js'
import { catalogOf } from './catalog/catalogOf.js'
import { catalogQuery } from './catalog/query.js'
import { CHANGE_COUNT, CHANGE_LOG_TRIGGERS, changeLogSetup, changesOfLog, READ_CHANGES } from './changeLog.js'
import { splitSqlite } from './parser.js'
import { planStatement } from './plan/planStatement.js'

/** SQLite whose writes give their rows through a `RETURNING` of ours: its statements run on connections the capture
 *  can't hold (a libSQL client's pool). */
const RETURNING_SQLITE_ENGINE: Engine = {
  loadCatalog: async (query) => catalogOf(await query(catalogQuery(true)), false),
  plan: planStatement,
  split: splitSqlite,
  failureAbortsTransaction: false,
}

/** The same on a libSQL server, whose database other processes open too, whatever file it has there. */
const LIBSQL_SERVER_ENGINE: Engine = {
  ...RETURNING_SQLITE_ENGINE,
  loadCatalog: async (query) => {
    const catalog = await RETURNING_SQLITE_ENGINE.loadCatalog(query)
    return { ...catalog, database: catalog.database ?? 'main' }
  },
}

/** The same on D1, which refuses temporary tables, and the pragmas naming its file and functions. */
const D1_ENGINE: Engine = {
  ...RETURNING_SQLITE_ENGINE,
  loadCatalog: async (query) => catalogOf(await query(catalogQuery(false)), false),
}

/** SQLite whose connections each log the rows their statements change, those their triggers and foreign keys change
 *  included (better-sqlite3, bun:sqlite, node:sqlite). */
const LOGGED_SQLITE_ENGINE: Engine = {
  loadCatalog: async (query) => catalogOf(await query(catalogQuery(true)), true),
  loadCatalogSync: (query) => catalogOf(query(catalogQuery(true)), true),
  changeLog: {
    triggers: CHANGE_LOG_TRIGGERS,
    setup: changeLogSetup,
    count: CHANGE_COUNT,
    read: READ_CHANGES,
    changesOf: changesOfLog,
  },
  plan: planStatement,
  split: splitSqlite,
  failureAbortsTransaction: false,
}
