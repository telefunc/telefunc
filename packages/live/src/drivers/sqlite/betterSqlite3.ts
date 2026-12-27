export { captureBetterSqlite3, isBetterSqlite3 }
export type { BetterSqlite3 }

import type { Rows } from '../../core/vocabulary.js'
import { planPragma } from '../../dialects/sqlite/plan/planPragma.js'
import type { LiveDatabase } from '../../engine/liveDatabase.js'
import type { RowsKind } from './sync/call.js'
import { SyncCapture, type TransactionFunction } from './sync/capture.js'

// The parts of better-sqlite3 used here, so that `better-sqlite3` stays the app's dependency.
type Prepared = {
  run(...params: unknown[]): unknown
  get(...params: unknown[]): unknown
  all(...params: unknown[]): unknown[]
  iterate(...params: unknown[]): IterableIterator<unknown>
  raw(toggle?: boolean): Prepared
  pluck(toggle?: boolean): Prepared
  expand(toggle?: boolean): Prepared
  safeIntegers(toggle?: boolean): Prepared
}
type Behavior = 'default' | 'deferred' | 'immediate' | 'exclusive'
type BetterSqlite3 = {
  prepare(text: string): Prepared
  exec(text: string): unknown
  pragma(source: string, options?: object): unknown
  transaction(fn: (...args: unknown[]) => unknown): TransactionFunction<Behavior>
  defaultSafeIntegers(toggle?: boolean): BetterSqlite3
  readonly inTransaction: boolean
  readonly memory: boolean
}

const BEHAVIORS: Behavior[] = ['default', 'deferred', 'immediate', 'exclusive']
const MODES = ['raw', 'pluck', 'expand', 'safeIntegers'] as const

/** Whether `client` is better-sqlite3's, not one of the libSQL and Turso packages that copy its API, whose file may be a
 *  copy of a server's database: only they tell a `maxWriteReplicationIndex()`. */
function isBetterSqlite3(client: object): client is BetterSqlite3 {
  if ('maxWriteReplicationIndex' in client) return false
  return 'prepare' in client && 'transaction' in client && 'inTransaction' in client && 'memory' in client
}

/** Captures every statement of a better-sqlite3 database, which is its one connection. */
function captureBetterSqlite3(db: BetterSqlite3, live: LiveDatabase): void {
  const prepare = db.prepare.bind(db)
  const exec = db.exec.bind(db)
  const pragma = db.pragma.bind(db)
  const defaultSafeIntegers = db.defaultSafeIntegers.bind(db)
  const inTransaction = () => db.inTransaction
  const prepareOurs = (text: string) => {
    const ours = prepare(text).raw()
    return (values: unknown[]) => ours.all(...values) as Rows
  }
  const capture = new SyncCapture({ db, inTransaction, prepare: prepareOurs, exec }, live)

  // The mode a statement gets as it's prepared: `new Database()` or `defaultSafeIntegers()` set it.
  let safeIntegers = typeof prepare('SELECT 1').pluck().get() === 'bigint'
  db.prepare = (text) => {
    const prepared = capture.prepared(() => prepare(text))
    return capturePrepared(prepared, { text, safeIntegers, prepare, capture })
  }
  db.defaultSafeIntegers = (on = true) => {
    safeIntegers = on
    defaultSafeIntegers(on)
    return db
  }
  db.exec = (text) => {
    capture.exec(text, [], exec)
    return db
  }
  // `pragma()` runs its statement past `prepare()`: seen only when it sets `temp_store`, which deletes the change log.
  db.pragma = (source, options) => {
    const text = `PRAGMA ${source}`
    const send = () => pragma(source, options)
    if (planPragma(text)?.kind === 'tempDropped') return capture.exec(text, [], send)
    return send()
  }
  // `db.transaction(fn)` runs `BEGIN` (or a savepoint, inside another) and its end past `prepare()`.
  db.transaction = capture.transactions(db.transaction.bind(db), BEHAVIORS)
}

/** Captures the methods of `prepared`, the app's statement of `text`; `prepare` is the database's own. */
function capturePrepared(
  prepared: Prepared,
  {
    text,
    safeIntegers,
    prepare,
    capture,
  }: { text: string; safeIntegers: boolean; prepare: BetterSqlite3['prepare']; capture: SyncCapture },
): Prepared {
  const modes = { raw: false, pluck: false, expand: false, safeIntegers }
  for (const mode of MODES) {
    const toggle = prepared[mode].bind(prepared)
    prepared[mode] = (on = true) => {
      modes[mode] = on
      toggle(on)
      return prepared
    }
  }
  const statement = {
    text,
    prepare: (ours: string) => prepare(ours).raw(modes.raw).safeIntegers(modes.safeIntegers),
  }
  // Rows come back one column (`pluck`) or nested (`expand`): no hidden columns.
  const rows = (): RowsKind => {
    if (modes.pluck || modes.expand) return 'other'
    if (modes.raw) return 'arrays'
    return 'objects'
  }
  prepared.all = capture.method(statement, prepared.all.bind(prepared), 'all', rows) as Prepared['all']
  prepared.get = capture.method(statement, prepared.get.bind(prepared), 'get', rows)
  prepared.run = capture.method(statement, prepared.run.bind(prepared), 'run', () => 'other')
  prepared.iterate = capture.iterate(statement, prepared.iterate.bind(prepared), rows) as Prepared['iterate']
  return prepared
}
