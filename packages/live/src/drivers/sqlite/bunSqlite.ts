export { captureBunSqlite, isBunSqlite }
export type { BunSqlite }

import type { Rows } from '../../core/vocabulary.js'
import type { LiveDatabase } from '../../engine/liveDatabase.js'
import { assert } from '../../util/assert.js'
import type { RowsKind } from './sync/call.js'
import { SyncCapture, type TransactionFunction } from './sync/capture.js'

// The parts of bun:sqlite used here.
type Prepared = {
  run(...params: unknown[]): unknown
  get(...params: unknown[]): unknown
  all(...params: unknown[]): unknown[]
  values(...params: unknown[]): unknown[][]
  raw(...params: unknown[]): unknown[][]
  iterate(...params: unknown[]): IterableIterator<unknown>
  as(Class: new () => unknown): Prepared
  safeIntegers(toggle?: boolean): Prepared
}
type Behavior = 'deferred' | 'immediate' | 'exclusive'
type BunSqlite = {
  prepare(text: string, ...params: unknown[]): Prepared
  query(text: string): Prepared
  run(text: string, ...params: unknown[]): unknown
  exec(text: string, ...params: unknown[]): unknown
  transaction(fn: (...args: unknown[]) => unknown): TransactionFunction<Behavior>
  readonly inTransaction: boolean
}

const CAPTURED = Symbol.for('@telefunc/live/captured')
const BEHAVIORS: Behavior[] = ['deferred', 'immediate', 'exclusive']

function isBunSqlite(client: object): client is BunSqlite {
  return 'query' in client && 'prepare' in client && 'transaction' in client && 'fileControl' in client
}

/** Captures every statement of a bun:sqlite database, which is its one connection. */
function captureBunSqlite(db: BunSqlite, live: LiveDatabase): void {
  const prepare = db.prepare.bind(db)
  const query = db.query.bind(db)
  const run = db.run.bind(db)
  const inTransaction = () => db.inTransaction
  const prepareOurs = (text: string) => {
    const ours = prepare(text)
    return (values: unknown[]) => ours.values(...values) as Rows
  }
  const capture = new SyncCapture({ db, inTransaction, prepare: prepareOurs, exec: (text) => run(text) }, live)

  // The mode a statement gets as it's prepared: `new Database(path, { safeIntegers })` set it.
  const [one] = prepare('SELECT 1').values()
  assert(one)
  const safeIntegers = typeof one[0] === 'bigint'
  const captured = (prepared: Prepared, text: string) => {
    // `query()` returns the statement it cached for the same text.
    if (CAPTURED in prepared) return prepared
    return capturePrepared(prepared, { text, safeIntegers, prepare, capture })
  }
  db.prepare = (text, ...params) =>
    captured(
      capture.prepared(() => prepare(text, ...params)),
      text,
    )
  db.query = (text) =>
    captured(
      capture.prepared(() => query(text)),
      text,
    )
  db.run = db.exec = (text, ...params) => capture.exec(text, params, (text) => run(text, ...params))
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
  }: { text: string; safeIntegers: boolean; prepare: BunSqlite['prepare']; capture: SyncCapture },
): Prepared {
  Object.defineProperty(prepared, CAPTURED, { value: true })
  const modes: { as?: new () => unknown; safeIntegers: boolean } = { safeIntegers }
  const setClass = prepared.as.bind(prepared)
  const setSafeIntegers = prepared.safeIntegers.bind(prepared)
  prepared.as = (Class) => {
    modes.as = Class
    return setClass(Class)
  }
  prepared.safeIntegers = (on = true) => {
    modes.safeIntegers = on
    return setSafeIntegers(on)
  }
  const statement = {
    text,
    prepare: (ours: string) => {
      const sent = prepare(ours).safeIntegers(modes.safeIntegers)
      if (modes.as) return sent.as(modes.as)
      return sent
    },
  }
  const objects = (): RowsKind => 'objects'
  // Rows come back as bytes (`raw`): no hidden columns.
  const other = (): RowsKind => 'other'
  prepared.all = capture.method(statement, prepared.all.bind(prepared), 'all', objects) as Prepared['all']
  prepared.get = capture.method(statement, prepared.get.bind(prepared), 'get', objects)
  prepared.values = capture.method(
    statement,
    prepared.values.bind(prepared),
    'values',
    () => 'arrays',
  ) as Prepared['values']
  prepared.raw = capture.method(statement, prepared.raw.bind(prepared), 'raw', other) as Prepared['raw']
  prepared.run = capture.method(statement, prepared.run.bind(prepared), 'run', other)
  prepared.iterate = capture.iterate(statement, prepared.iterate.bind(prepared), objects) as Prepared['iterate']
  return prepared
}
