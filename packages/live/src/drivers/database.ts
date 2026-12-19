export { liveDatabaseOf, liveDatabaseOfFile, isDatabaseClient, usePostgres }
export type { DatabaseClient }

import { importPostgres } from '#postgres'
import { ACCESS_QUERY, LOCKED_TABLES, ROLE_QUERY } from '../dialects/postgres/access.js'
import { D1_ENGINE, LOGGED_SQLITE_ENGINE, RETURNING_SQLITE_ENGINE } from '../dialects/sqlite/engine.js'
import { LiveDatabase, type Engine, type LiveOptions } from '../engine/liveDatabase.js'
import { assertUsage } from '../util/assert.js'
import { processWide } from '../util/processWide.js'
import { captureBetterSqlite3, isBetterSqlite3, type BetterSqlite3 } from './betterSqlite3.js'
import { captureBunSqlite, isBunSqlite, type BunSqlite } from './bunSqlite.js'
import { captureD1, isD1, type D1 } from './d1.js'
import { captureLibsql, isLibsql, type Libsql } from './libsql.js'
import { captureNodeSqliteFile, wrappedFile } from './nodeSqlite.js'
import { capturePg, pgConnectionTarget, type PgClient, type PgPool } from './pg.js'
import { capturePglite, type Pglite } from './pglite.js'
import { capturePostgresJs, isPostgresJs, postgresJsConnectionTarget, type PostgresJs } from './postgresJs.js'

/** What an ORM sends its SQL through: a `pg.Pool` or `pg.Client`, a postgres.js `sql`, a PGlite instance, a
 *  better-sqlite3 or bun:sqlite database, a local libSQL client, a D1 binding. */
type DatabaseClient = PgPool | PgClient | Pglite | PostgresJs | BetterSqlite3 | BunSqlite | Libsql | D1

type PostgresEngine = typeof import('../dialects/postgres/engine.js')

/** Postgres's planner, catalog and parser (libpg-query), loaded once a Postgres client loads its catalog: an app on
 *  SQLite doesn't load them. */
const postgres = processWide(`postgres ${import.meta.url}`, () => ({ engine: undefined as PostgresEngine | undefined }))
const POSTGRES_ENGINE: Engine = {
  loadCatalog: async (query) => (postgres.engine ??= await importPostgres()).loadCatalog(query),
  plan: (text, catalog, searchPath) => postgres.engine!.plan(text, catalog, searchPath),
  split: (text) => postgres.engine!.split(text),
  session: {
    access: ACCESS_QUERY,
    role: ROLE_QUERY,
    immediate: 'SET CONSTRAINTS ALL IMMEDIATE',
    locked: LOCKED_TABLES,
  },
  failureAbortsTransaction: true,
}

const PGLITE_ENGINE: Engine = { ...POSTGRES_ENGINE, inProcess: true }

/** Gives the Postgres engine where this package can't import it itself: `@telefunc/live/postgres`. */
function usePostgres(engine: PostgresEngine): void {
  postgres.engine = engine
}

type Known = { live: LiveDatabase; options: LiveOptions }

/** By client: a client one copy of this package wraps is captured once, whichever copies wrap it. */
const databases = processWide('databases', () => new WeakMap<object, Known>())
/** By what a Postgres client connects to and how its sessions start: a client joins the live database of the clients
 *  before it that start alike (a pool per request, as a Worker needs). Its role and `search_path` are its own from the
 *  start, so a client starting otherwise has a live database of its own. */
const targets = processWide('databaseTargets', () => new Map<string, Known>())

/** The live database of `client`, which captures its statements from now on. Several ORMs over one pool share it, and
 *  so do the clients of one database whose sessions start alike. */
function liveDatabaseOf(client: DatabaseClient, options: LiveOptions): LiveDatabase {
  const wrapped = databases.get(client)
  if (wrapped) return sameDatabase(wrapped, options)
  const target = connectionTarget(client)
  let database = target === undefined ? undefined : targets.get(target)
  if (database) sameDatabase(database, options)
  else {
    database = { live: new LiveDatabase(options, engineOf(client)), options }
    if (target !== undefined) targets.set(target, database)
  }
  capture(client, database.live)
  databases.set(client, database)
  return database.live
}

function capture(client: DatabaseClient, live: LiveDatabase): void {
  if (isBetterSqlite3(client)) captureBetterSqlite3(client, live)
  else if (isBunSqlite(client)) captureBunSqlite(client, live)
  else if (isD1(client)) captureD1(client, live)
  else if (isLibsql(client)) captureLibsql(client, live)
  else if (isPostgresJs(client)) capturePostgresJs(client, live)
  else if (isPglite(client)) capturePglite(client, live)
  else {
    assertUsage(
      !('totalCount' in client) || client.totalCount === 0,
      'Wrap the database before running any query through its pg.Pool: the connections it already opened would not be captured.',
    )
    capturePg(client, live)
  }
}

/** What a Postgres client connects to and how its sessions start. A PGlite database is its own. */
function connectionTarget(client: DatabaseClient): string | undefined {
  if (isBetterSqlite3(client) || isBunSqlite(client) || isD1(client) || isLibsql(client)) return undefined
  if (isPostgresJs(client)) return postgresJsConnectionTarget(client)
  return isPglite(client) ? undefined : pgConnectionTarget(client)
}

/** The live database of the SQLite file at `path`, which captures the statements of every node:sqlite connection on
 *  it from now on, whoever opens it. */
function liveDatabaseOfFile(path: string, options: LiveOptions): LiveDatabase {
  const known = wrappedFile(path)
  if (known) return sameDatabase(known, options)
  const live = new LiveDatabase(options, LOGGED_SQLITE_ENGINE)
  captureNodeSqliteFile(path, { live, options })
  return live
}

function sameDatabase(known: Known, options: LiveOptions): LiveDatabase {
  assertUsage(
    options.transport === undefined || options.transport === known.options.transport,
    'Pass the same `transport` to every live*() wrapper of one database.',
  )
  assertUsage(
    options.name === undefined || options.name === known.options.name,
    'Pass the same `name` to every live*() wrapper of one database.',
  )
  return known.live
}

function engineOf(client: DatabaseClient): Engine {
  if (isBetterSqlite3(client) || isBunSqlite(client)) return LOGGED_SQLITE_ENGINE
  if (isD1(client)) return D1_ENGINE
  if (isLibsql(client)) return RETURNING_SQLITE_ENGINE
  return isPglite(client) ? PGLITE_ENGINE : POSTGRES_ENGINE
}

function isDatabaseClient(value: unknown): value is DatabaseClient {
  if (typeof value === 'function') return isPostgresJs(value as never)
  if (typeof value !== 'object' || value === null) return false
  const sqlite = isBetterSqlite3(value) || isBunSqlite(value) || isLibsql(value) || isD1(value)
  return sqlite || typeof (value as PgClient).query === 'function'
}

function isPglite(client: Exclude<DatabaseClient, BetterSqlite3 | BunSqlite | Libsql | D1>): client is Pglite {
  return 'transaction' in client && 'exec' in client
}
