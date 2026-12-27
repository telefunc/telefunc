export { liveDatabaseOfFile, captureNodeSqlite, isNodeSqlite, nodeSqliteTarget }
export type { NodeSqlite }

import type { Rows } from '../../core/vocabulary.js'
import { LOGGED_SQLITE_ENGINE } from '../../dialects/sqlite/engine.js'
import { builtin } from '../../util/builtin.js'
import { LiveDatabase, type LiveOptions } from '../../engine/liveDatabase.js'
import { processWide } from '../../util/processWide.js'
import { sameDatabase, targets } from '../database.js'
import { captureSyncSqlite, type RowsKind } from './syncSqlite.js'

// The parts of node:sqlite used here.
type Prepared = {
  all(...params: unknown[]): unknown[]
  get(...params: unknown[]): unknown
  run(...params: unknown[]): unknown
  iterate(...params: unknown[]): Iterator<unknown>
  setReturnArrays(on: boolean): void
  setReadBigInts(on: boolean): void
}
type NodeSqlite = {
  prepare(text: string, ...options: unknown[]): Prepared
  exec(text: string): void
  location(): string | null
  readonly isOpen: boolean
  readonly isTransaction: boolean
}
type Capture = ReturnType<typeof captureConnection>

/** Makes a live database of the SQLite file at `path` capture the statements of every node:sqlite connection on it
 *  from now on, whoever opens it. */
function liveDatabaseOfFile(path: string, options: LiveOptions): void {
  const target = fileTarget(locationOf(path))
  const known = targets.get(target)
  if (known) {
    sameDatabase(known, options)
    return
  }
  targets.set(target, { live: new LiveDatabase(options, LOGGED_SQLITE_ENGINE), options })
  captureConnections()
}

function isNodeSqlite(client: object): client is NodeSqlite {
  return 'prepare' in client && 'exec' in client && 'location' in client && 'isTransaction' in client
}

/** The file of `db`, whose live database is the one of every connection on it; `undefined` in memory. */
function nodeSqliteTarget(db: NodeSqlite): string | undefined {
  const location = db.location()
  return location === null ? undefined : fileTarget(location)
}

/** Captures the statements of `db`, and of every other connection on its file. */
function captureNodeSqlite(db: NodeSqlite, live: LiveDatabase): void {
  inMemory.databases.set(db, live)
  captureConnections()
}

function fileTarget(location: string): string {
  return `node:sqlite ${location}`
}

/** The live databases of connections in memory. */
const inMemory = processWide('nodeSqliteInMemory', () => ({ databases: new WeakMap<object, LiveDatabase>() }))
/** The connections no live database follows, since one was last wrapped. */
const unwrapped = processWide('nodeSqliteUnwrapped', () => ({ connections: new WeakSet<object>() }))

/**
 * Captures every node:sqlite connection a live database follows from now on, whoever opens it: an ORM may open its own
 * and keep them (Prisma opens one per transaction). Called again once another database is wrapped.
 * `DatabaseSync.prototype` is hooked once per process; any other connection runs as before.
 */
function captureConnections(): void {
  // A connection already open on the file just wrapped is captured from its next statement.
  unwrapped.connections = new WeakSet()
  processWide('nodeSqliteHook', hookDatabaseSync)
}

/** The live database that follows `db`: its own in memory, else its file's, by the path `location()` gives. */
function liveOf(db: NodeSqlite): LiveDatabase | undefined {
  const target = nodeSqliteTarget(db)
  return target === undefined ? inMemory.databases.get(db) : targets.get(target)?.live
}

function hookDatabaseSync(): true {
  const { DatabaseSync } = builtin('node:sqlite') as { DatabaseSync: { prototype: NodeSqlite } }
  const proto = DatabaseSync.prototype
  const { prepare, exec } = proto
  /** The capture of each connection a live database follows, made at its first statement. */
  const connections = new WeakMap<NodeSqlite, Capture>()
  const captureOf = (db: NodeSqlite): Capture | null => {
    // A closed connection fails as it would.
    if (!db.isOpen || unwrapped.connections.has(db)) return null
    let capture = connections.get(db)
    if (capture) return capture
    const live = liveOf(db)
    if (!live) {
      unwrapped.connections.add(db)
      return null
    }
    capture = captureConnection(db, live, prepare, exec)
    connections.set(db, capture)
    return capture
  }
  proto.prepare = function (this: NodeSqlite, text: string, ...options: unknown[]) {
    const capture = captureOf(this)
    const prepared = prepare.call(this, text, ...options)
    return capture ? capture.statement(prepared, text) : prepared
  }
  proto.exec = function (this: NodeSqlite, text: string) {
    const capture = captureOf(this)
    if (!capture) return exec.call(this, text)
    capture.exec(text, [], (text) => exec.call(this, text))
  }
  return true
}

/** Captures `db`, one connection; `prepare` and `exec` are node:sqlite's own. Transactions are its `exec('BEGIN')`. */
function captureConnection(
  db: NodeSqlite,
  live: LiveDatabase,
  prepare: NodeSqlite['prepare'],
  exec: NodeSqlite['exec'],
) {
  const ours = (text: string) => prepare.call(db, text)
  // How the connection returns rows unless a statement says otherwise: `new DatabaseSync(path, options)` chose.
  const sample = ours('SELECT 1 AS "x"').get() as Record<string, unknown> | unknown[]
  const defaults = { arrays: Array.isArray(sample), bigInts: typeof Object.values(sample)[0] === 'bigint' }
  const capture = captureSyncSqlite(
    {
      db,
      inTransaction: () => db.isTransaction,
      rows: (text, values) => {
        const prepared = ours(text)
        prepared.setReturnArrays(true)
        return prepared.all(...values) as Rows
      },
      exec: (text) => exec.call(db, text),
    },
    live,
  )
  return {
    exec: capture.exec,
    /** `prepared`, the app's statement of `text`, with its methods captured. */
    statement(prepared: Prepared, text: string): Prepared {
      const modes = { ...defaults }
      const setReturnArrays = prepared.setReturnArrays.bind(prepared)
      const setReadBigInts = prepared.setReadBigInts.bind(prepared)
      prepared.setReturnArrays = (on) => {
        setReturnArrays(on)
        modes.arrays = on
      }
      prepared.setReadBigInts = (on) => {
        setReadBigInts(on)
        modes.bigInts = on
      }
      const statement = {
        text,
        prepare: (text: string) => {
          const sent = ours(text)
          sent.setReturnArrays(modes.arrays)
          sent.setReadBigInts(modes.bigInts)
          return sent
        },
      }
      const rows = (): RowsKind => (modes.arrays ? 'arrays' : 'objects')
      prepared.all = capture.method(statement, prepared.all.bind(prepared), 'all', rows) as Prepared['all']
      prepared.get = capture.method(statement, prepared.get.bind(prepared), 'get', rows)
      prepared.run = capture.method(statement, prepared.run.bind(prepared), 'run', () => 'other')
      prepared.iterate = capture.iterate(statement, prepared.iterate.bind(prepared), rows)
      return prepared
    },
  }
}

/** The path SQLite's `location()` gives for `path`: absolute, its links resolved (the file may not exist yet). */
function locationOf(path: string): string {
  const { realpathSync } = builtin('node:fs')
  const { basename, dirname, join, resolve } = builtin('node:path')
  const absolute = resolve(path)
  try {
    return realpathSync(absolute)
  } catch {}
  try {
    return join(realpathSync(dirname(absolute)), basename(absolute))
  } catch {
    return absolute
  }
}
