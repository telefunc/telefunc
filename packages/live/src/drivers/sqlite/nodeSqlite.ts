export { liveDatabaseOfFile, captureNodeSqlite, isNodeSqlite, nodeSqliteTarget }
export type { NodeSqlite }

import type { Rows } from '../../core/vocabulary.js'
import { LOGGED_SQLITE_ENGINE } from '../../dialects/sqlite/engine.js'
import { builtin } from '../../util/builtin.js'
import type { LiveDatabase, LiveOptions } from '../../engine/liveDatabase.js'
import { processWide } from '../../util/processWide.js'
import { databaseAt, liveDatabaseAt } from '../database.js'
import type { RowsKind } from './sync/call.js'
import { SyncCapture } from './sync/capture.js'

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

/** Makes a live database of the SQLite file at `path` capture the statements of every node:sqlite connection on it
 *  from now on, whoever opens it. */
function liveDatabaseOfFile(path: string, options: LiveOptions): void {
  databaseAt(fileTarget(locationOf(path)), LOGGED_SQLITE_ENGINE, options)
  captureConnections()
}

function isNodeSqlite(client: object): client is NodeSqlite {
  return 'prepare' in client && 'exec' in client && 'location' in client && 'isTransaction' in client
}

/** The file of `db`, whose live database is the one of every connection on it; `undefined` in memory. */
function nodeSqliteTarget(db: NodeSqlite): string | undefined {
  const location = db.location()
  if (location === null) return undefined
  return fileTarget(location)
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
  if (target === undefined) return inMemory.databases.get(db)
  return liveDatabaseAt(target)
}

function hookDatabaseSync(): true {
  const { DatabaseSync } = builtin('node:sqlite') as { DatabaseSync: { prototype: NodeSqlite } }
  const proto = DatabaseSync.prototype
  const { prepare, exec } = proto
  /** The connections a live database follows, each captured from its first statement. */
  const captured = new WeakMap<NodeSqlite, CapturedConnection>()
  const capturedOf = (db: NodeSqlite): CapturedConnection | undefined => {
    // A closed connection fails as it would.
    if (!db.isOpen || unwrapped.connections.has(db)) return undefined
    let connection = captured.get(db)
    if (connection) return connection
    const live = liveOf(db)
    if (!live) {
      unwrapped.connections.add(db)
      return undefined
    }
    connection = new CapturedConnection(db, live, { prepare, exec })
    captured.set(db, connection)
    return connection
  }
  proto.prepare = function (this: NodeSqlite, text: string, ...options: unknown[]) {
    const connection = capturedOf(this)
    const native = () => prepare.call(this, text, ...options)
    if (!connection) return native()
    return connection.prepare(native, text)
  }
  proto.exec = function (this: NodeSqlite, text: string) {
    const connection = capturedOf(this)
    if (connection) connection.exec(text)
    else exec.call(this, text)
  }
  return true
}

/** A connection a live database follows; `native`: node:sqlite's own methods. Its transactions are its
 *  `exec('BEGIN')`. */
class CapturedConnection {
  private readonly capture: SyncCapture
  private readonly native: { prepare(text: string): Prepared; exec(text: string): void }
  /** How the connection returns rows unless a statement says otherwise: `new DatabaseSync(path, options)` chose. */
  private readonly defaults: { arrays: boolean; bigInts: boolean }

  constructor(db: NodeSqlite, live: LiveDatabase, { prepare, exec }: Pick<NodeSqlite, 'prepare' | 'exec'>) {
    this.native = { prepare: (text) => prepare.call(db, text), exec: (text) => exec.call(db, text) }
    const sample = this.native.prepare('SELECT 1 AS "x"').get() as Record<string, unknown> | unknown[]
    this.defaults = { arrays: Array.isArray(sample), bigInts: typeof Object.values(sample)[0] === 'bigint' }
    const prepareOurs = (text: string) => {
      const ours = this.native.prepare(text)
      ours.setReturnArrays(true)
      return (values: unknown[]) => ours.all(...values) as Rows
    }
    const inTransaction = () => db.isTransaction
    this.capture = new SyncCapture({ db, inTransaction, prepare: prepareOurs, exec: this.native.exec }, live)
  }

  exec(text: string): void {
    this.capture.exec(text, [], this.native.exec)
  }

  /** The app's statement of `text`, which `native` prepares, its methods captured. */
  prepare(native: () => Prepared, text: string): Prepared {
    const { capture } = this
    const prepared = capture.prepared(native)
    const modes = { ...this.defaults }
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
      prepare: (ours: string) => {
        const sent = this.native.prepare(ours)
        sent.setReturnArrays(modes.arrays)
        sent.setReadBigInts(modes.bigInts)
        return sent
      },
    }
    const rows = (): RowsKind => {
      if (modes.arrays) return 'arrays'
      return 'objects'
    }
    prepared.all = capture.method(statement, prepared.all.bind(prepared), 'all', rows) as Prepared['all']
    prepared.get = capture.method(statement, prepared.get.bind(prepared), 'get', rows)
    prepared.run = capture.method(statement, prepared.run.bind(prepared), 'run', () => 'other')
    prepared.iterate = capture.iterate(statement, prepared.iterate.bind(prepared), rows)
    return prepared
  }
}

/** The path SQLite's `location()` gives for `path`: absolute, its links resolved (the file may not exist yet). */
function locationOf(path: string): string {
  const { realpathSync } = builtin('node:fs')
  const { basename, dirname, join, resolve } = builtin('node:path')
  const absolute = resolve(path)
  try {
    return realpathSync(absolute)
  } catch {
    // Not created yet.
  }
  try {
    return join(realpathSync(dirname(absolute)), basename(absolute))
  } catch {
    return absolute
  }
}
