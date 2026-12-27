export { LOGGED_SQLITE_ENGINE, D1_ENGINE }

import type { Engine } from '../../engine/engine.js'
import { catalogOf } from './catalog/catalogOf.js'
import { catalogQuery } from './catalog/query.js'
import { CHANGE_COUNT, CHANGE_LOG_TRIGGERS, changeLogSetup, changesOfLog, READ_CHANGES } from './changeLog.js'
import { splitSqlite } from './parser.js'
import { planStatement } from './plan/planStatement.js'

/** D1, whose writes give their rows through a `RETURNING` of ours: it refuses the temporary tables a change log needs,
 *  and the pragmas naming its file and functions. */
const D1_ENGINE: Engine = {
  loadCatalog: async (query) => catalogOf(await query(catalogQuery(false)), false),
  plan: planStatement,
  split: splitSqlite,
  failureAbortsTransaction: false,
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
