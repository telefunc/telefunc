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
import { captureNodeSqliteFiles, locationOf } from './nodeSqlite.js'
import { capturePg, pgConnectionTarget, type PgClient, type PgPool } from './pg.js'
import { capturePglite, isPglite, type Pglite } from './pglite.js'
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

/** A client one kind of driver takes: its engine, how to capture its statements, and what it connects to and how its
 *  sessions start (`targets`), unless it is a database of its own. */
type Driven = { engine: Engine; capture(live: LiveDatabase): void; target(): string | undefined }

/** One kind of client: `is` tells it apart from the kinds before it. */
function driver<C extends object>({
  is,
  capture,
  engine,
  target,
}: {
  is: (client: object) => client is C
  capture: (client: C, live: LiveDatabase) => void
  engine: Engine
  target?: (client: C) => string | undefined
}): (client: object) => Driven | undefined {
  return (client) =>
    is(client) ? { engine, capture: (live) => capture(client, live), target: () => target?.(client) } : undefined
}

/** The kinds of clients, each told apart from those before it. */
const DRIVERS = [
  driver({ is: isBetterSqlite3, capture: captureBetterSqlite3, engine: LOGGED_SQLITE_ENGINE }),
  driver({ is: isBunSqlite, capture: captureBunSqlite, engine: LOGGED_SQLITE_ENGINE }),
  driver({ is: isD1, capture: captureD1, engine: D1_ENGINE }),
  driver({ is: isLibsql, capture: captureLibsql, engine: RETURNING_SQLITE_ENGINE }),
  driver({ is: isPostgresJs, capture: capturePostgresJs, engine: POSTGRES_ENGINE, target: postgresJsConnectionTarget }),
  driver({ is: isPglite, capture: capturePglite, engine: PGLITE_ENGINE }),
  driver({ is: isPg, capture: capturePg, engine: POSTGRES_ENGINE, target: pgConnectionTarget }),
]

/** By client: a client one copy of this package wraps is captured once, whichever copies wrap it. */
const databases = processWide('databases', () => new WeakMap<object, Known>())
/** By what a client connects to: a Postgres client joins the live database of the clients before it that start alike
 *  (a pool per request, as a Worker needs), its role and `search_path` being its own from the start, so a client
 *  starting otherwise has a live database of its own; a node:sqlite connection, the live database of its file. */
const targets = processWide('databaseTargets', () => new Map<string, Known>())

/** The live database of `client`, which captures its statements from now on. Several ORMs over one pool share it, and
 *  so do the clients of one database whose sessions start alike. */
function liveDatabaseOf(client: DatabaseClient, options: LiveOptions): LiveDatabase {
  const wrapped = databases.get(client)
  if (wrapped) return sameDatabase(wrapped, options)
  const driven = drivenOf(client)
  assertUsage(driven, 'Pass a pg, postgres.js, PGlite, better-sqlite3, bun:sqlite, libSQL or D1 client.')
  const target = driven.target()
  let database = target === undefined ? undefined : targets.get(target)
  if (database) sameDatabase(database, options)
  else {
    database = { live: new LiveDatabase(options, driven.engine), options }
    if (target !== undefined) targets.set(target, database)
  }
  driven.capture(database.live)
  databases.set(client, database)
  return database.live
}

/** The live database of the SQLite file at `path`, which captures the statements of every node:sqlite connection on
 *  it from now on, whoever opens it. */
function liveDatabaseOfFile(path: string, options: LiveOptions): LiveDatabase {
  const target = fileTarget(locationOf(path))
  const known = targets.get(target)
  if (known) return sameDatabase(known, options)
  const live = new LiveDatabase(options, LOGGED_SQLITE_ENGINE)
  targets.set(target, { live, options })
  captureNodeSqliteFiles((location) => targets.get(fileTarget(location))?.live)
  return live
}

function fileTarget(location: string): string {
  return `node:sqlite ${location}`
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

function drivenOf(client: object): Driven | undefined {
  for (const tell of DRIVERS) {
    const driven = tell(client)
    if (driven) return driven
  }
  return undefined
}

function isDatabaseClient(value: unknown): value is DatabaseClient {
  if (typeof value === 'function') return isPostgresJs(value as never)
  return typeof value === 'object' && value !== null && drivenOf(value) !== undefined
}

/** A `pg.Pool` or `pg.Client`: what is left that sends SQL through `query()`. */
function isPg(client: object): client is PgPool | PgClient {
  return typeof (client as PgClient).query === 'function'
}
