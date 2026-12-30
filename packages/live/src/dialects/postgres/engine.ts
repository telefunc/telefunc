export { POSTGRES_ENGINE, PGLITE_ENGINE }

import type { Engine } from '../../engine/engine.js'
import { ACCESS_QUERY, LOCKED_TABLES, ROLE_QUERY } from './access.js'
import { loadCatalog } from './catalog/loadCatalog.js'
import { planStatement } from './plan/planStatement.js'
import { splitPostgres } from './sql.js'

const POSTGRES_ENGINE: Engine = {
  loadCatalog,
  plan: planStatement,
  split: splitPostgres,
  session: {
    access: ACCESS_QUERY,
    role: ROLE_QUERY,
    immediate: 'SET CONSTRAINTS ALL IMMEDIATE',
    locked: LOCKED_TABLES,
  },
  failureAbortsTransaction: true,
}

const PGLITE_ENGINE: Engine = { ...POSTGRES_ENGINE, inProcess: true }
