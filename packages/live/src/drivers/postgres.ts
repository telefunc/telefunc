export { livePostgresOf, isPostgresClient }
export type { PostgresClient }

import { ACCESS_QUERY, LOCKED_TABLES, ROLE_QUERY } from '../dialects/postgres/access.js'
import * as postgres from '../dialects/postgres/engine.js'
import type { Engine, LiveDatabase, LiveOptions } from '../engine/liveDatabase.js'
import { driver, isClientOf, liveDatabaseOf } from './database.js'
import { capturePg, pgConnectionTarget, type PgClient, type PgPool } from './pg.js'
import { capturePglite, isPglite, type Pglite } from './pglite.js'
import { capturePostgresJs, isPostgresJs, postgresJsConnectionTarget, type PostgresJs } from './postgresJs.js'

/** What an ORM sends its SQL through on Postgres: a `pg.Pool` or `pg.Client`, a postgres.js `sql`, a PGlite instance. */
type PostgresClient = PgPool | PgClient | Pglite | PostgresJs

const POSTGRES_ENGINE: Engine = {
  loadCatalog: postgres.loadCatalog,
  plan: postgres.plan,
  split: postgres.split,
  session: {
    access: ACCESS_QUERY,
    role: ROLE_QUERY,
    immediate: 'SET CONSTRAINTS ALL IMMEDIATE',
    locked: LOCKED_TABLES,
  },
  failureAbortsTransaction: true,
}

const PGLITE_ENGINE: Engine = { ...POSTGRES_ENGINE, inProcess: true }

/** The kinds of Postgres clients, each told apart from those before it. */
const DRIVERS = [
  driver({ is: isPostgresJs, capture: capturePostgresJs, engine: POSTGRES_ENGINE, target: postgresJsConnectionTarget }),
  driver({ is: isPglite, capture: capturePglite, engine: PGLITE_ENGINE }),
  driver({ is: isPg, capture: capturePg, engine: POSTGRES_ENGINE, target: pgConnectionTarget }),
]

/** The live database of `client` (`liveDatabaseOf()`). */
function livePostgresOf(client: PostgresClient, options: LiveOptions): LiveDatabase {
  return liveDatabaseOf(client, DRIVERS, options)
}

function isPostgresClient(value: unknown): value is PostgresClient {
  return isClientOf(value, DRIVERS)
}

/** A `pg.Pool` or `pg.Client`: what is left that sends SQL through `query()`, bar a bun:sqlite database. */
function isPg(client: object): client is PgPool | PgClient {
  return typeof (client as PgClient).query === 'function' && !('prepare' in client && 'exec' in client)
}
