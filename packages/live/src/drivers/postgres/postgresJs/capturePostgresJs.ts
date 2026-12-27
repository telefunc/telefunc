export { capturePostgresJs, postgresJsConnectionTarget }

// slopzero-ignore edge-top-level-node-import: Workers have it with `nodejs_compat`, which Postgres drivers need
import { AsyncLocalStorage } from 'node:async_hooks'
import { raceTimeout } from 'telefunc/__internal'
import { HIDDEN_PREFIX } from '../../../core/vocabulary.js'
import type { LiveDatabase } from '../../../engine/liveDatabase.js'
import { processWide } from '../../../util/processWide.js'
import { Turns } from '../../turns.js'
import { OURS, oursOn, takeOurRow } from './ours.js'
import { handlerOf, type PostgresJs, type Query, type Reserved, type Scope, type ScopeCallback } from './postgresJs.js'
import { runQuery } from './runQuery.js'
import { STEP } from './steps.js'
import type { Target } from './target.js'

/** How many postgres.js clients were captured: each is numbered, its transactions and reserved connections with it. Two
 *  clients may turn rows into results apart (`transform`, `types`): their reads share no result. */
const clients = processWide('postgresJsClients', () => ({ count: 0 }))
const turns = processWide('postgresJsTurns', () => new Turns())
/** The transaction whose `sql.begin()` is running. */
const transactions = processWide('postgresJsTransactions', () => new AsyncLocalStorage<Target>())
const TARGETS = Symbol.for('@telefunc/live/postgresJsTargets')

/** What `sql` connects to, and how its sessions start; `undefined` when a function names its user. */
function postgresJsConnectionTarget({ options }: PostgresJs): string | undefined {
  const { host, port, user, database, connection } = options
  if (typeof user === 'function') return undefined
  return `${host.join(',')}:${port.join(',')} ${JSON.stringify({ user, database, ...connection })}`
}

/** Captures every statement of a postgres.js `sql`: its own, and those of its transactions and reserved connections. */
function capturePostgresJs(sql: PostgresJs, live: LiveDatabase): void {
  const targets = captureQueries(Object.getPrototypeOf(sql.unsafe('')))
  const target: Target = {
    live,
    sql,
    pool: sql,
    client: clients.count++,
    connection: undefined,
    shared: true,
    running: new Set(),
  }
  // With one connection, a `BEGIN` sent through `sql` holds for the statements after it.
  if (sql.options.max === 1) target.connection = sql
  captureOn(sql, target, targets)
  endAfterRunning(sql, target)
  exemptOurs(sql.options)
  const { onclose } = sql.options
  sql.options.onclose = (id, error) => {
    if (target.connection) live.session(target.connection).replaced()
    onclose?.(id, error)
  }
  captureTransactions(sql, target, targets)
  captureReserved(sql, target, targets)
}

/** Makes `sql.end()` wait for the statements sent before it, as postgres.js does for those that reached it: ours may
 *  not have yet. */
function endAfterRunning(sql: PostgresJs, { running }: Target): void {
  const end = sql.end.bind(sql)
  sql.end = async ({ timeout = null } = {}) => {
    const ran = Promise.all(running)
    if (timeout === null) {
      await ran
      return end()
    }
    const started = Date.now()
    await raceTimeout(ran, timeout * 1000, () => [])
    return end({ timeout: Math.max(0, timeout - (Date.now() - started) / 1000) })
  }
  // `await using sql`, on postgres.js 4.
  if (Symbol.asyncDispose in sql) Object.assign(sql, { [Symbol.asyncDispose]: () => sql.end() })
}

function captureTransactions(sql: PostgresJs, target: Target, targets: WeakMap<object, Target>): void {
  const { live } = target
  const begin = sql.begin.bind(sql)
  sql.begin = (...args) => {
    const callback = args.pop() as ScopeCallback
    const connection = { savepoints: 0 }
    const session = live.session(connection)
    if (target.connection) session.sharesConnection(live.session(target.connection))
    const transaction = { ...target, connection, shared: false }
    const [modes = ''] = args
    return transactions.run(transaction, () =>
      begin(...args, (scope: Scope) => {
        // postgres.js 4 sent its `BEGIN` through `query.handle()`, 3 past it.
        if (!session.isOpen()) live.statementFor(connection, `begin ${modes}`, []).succeeded([])
        return runScope(scope, callback, transaction, targets)
      }),
    )
  }
}

function captureReserved(sql: PostgresJs, target: Target, targets: WeakMap<object, Target>): void {
  const { live } = target
  const reserve = sql.reserve.bind(sql)
  const capture = (reserved: Reserved) => {
    if (target.connection) live.session(reserved).sharesConnection(live.session(target.connection))
    captureOn(reserved, { ...target, sql: reserved, connection: reserved, shared: false }, targets)
  }
  sql.reserve = () => {
    const reserving = reserve()
    // Before the caller gets it, who also gets its failure.
    reserving.then(capture, () => {})
    return reserving
  }
}

/** Captures the statements sent through `sql`: a client, a scope, or a reserved connection. */
function captureOn(sql: PostgresJs, target: Target, targets: WeakMap<object, Target>): void {
  targets.set(handlerOf(sql), target)
  // Each file's query has a handler of its own, which reads it.
  const file = sql.file.bind(sql)
  sql.file = (...args) => {
    const query = file(...args)
    targets.set(query.handler, target)
    return query
  }
}

/** The client's `transform` is for the app's columns and rows: ours keep their names, and their values as Postgres sent
 *  them. */
function exemptOurs({ transform: { column, value, row } }: PostgresJs['options']): void {
  const { from: fromName } = column
  const { from: fromValue } = value
  const { from: fromRow } = row
  if (fromName)
    column.from = (name) => {
      if (name.startsWith(HIDDEN_PREFIX)) return name
      return fromName(name)
    }
  if (fromValue)
    value.from = (v, of) => {
      if (of.name.startsWith(HIDDEN_PREFIX)) return v
      return fromValue(v, of)
    }
  if (fromRow)
    row.from = (r) => {
      if (takeOurRow()) return r
      return fromRow(r)
    }
}

/** Runs `callback` on `scope`, whose statements are captured, until each one it sent ended: postgres.js 4 refuses those
 *  still waiting for their turn once the transaction ends. */
async function runScope(
  scope: Scope,
  callback: ScopeCallback,
  transaction: Target & { connection: { savepoints: number } },
  targets: WeakMap<object, Target>,
): Promise<unknown> {
  const { live, connection } = transaction
  captureOn(scope, { ...transaction, sql: scope }, targets)
  for (const method of ['savepoint', 'begin'] as const) {
    const nest = scope[method]?.bind(scope)
    if (!nest) continue
    scope[method] = (...args) => {
      const inner = args.pop() as ScopeCallback
      // postgres.js names its savepoint and sends it before the callback: ours stands for it.
      const name = `${HIDDEN_PREFIX}${connection.savepoints++}`
      live.session(connection).savepoint(name)
      const done = nest(...args, (nested: Scope) => runScope(nested, inner, transaction, targets))
      done.catch(() => live.session(connection).rollbackTo(name))
      return done
    }
  }
  try {
    const result = callback(scope)
    if (Array.isArray(result)) return await Promise.all(result)
    return await result
  } finally {
    await turns.take(connection, async () => {})
  }
}

/** Patches the `Query` class of this copy of postgres.js once; returns the handlers whose queries are captured. */
function captureQueries(query: Query): WeakMap<object, Target> {
  const known = Reflect.get(query, TARGETS) as WeakMap<object, Target> | undefined
  if (known) return known
  const targets = new WeakMap<object, Target>()
  const handle = query.handle
  query.handle = function (this: Query) {
    const target = targets.get(this.handler) ?? transactionTarget(this)
    if (!target || this.executed || OURS in this) return handle.call(this)
    // postgres.js 3 sends the `BEGIN` of `sql.begin()` through `sql`, before its transaction has a connection: the
    // transaction records it, and its statements load no catalog.
    if (this.options.onexecute) return tracked(target, beginOnceReady(this, target))
    this.executed = true
    const { connection } = target
    if (!connection || STEP in this) return tracked(target, runQuery(this, target))
    return tracked(
      target,
      turns.take(connection, (planned) => runQuery(this, target, planned)),
    )
  }
  async function beginOnceReady(begin: Query, { live, connection = {}, sql, pool, shared }: Target): Promise<void> {
    try {
      await live.ready(connection, oursOn(sql, pool), shared)
    } catch (err) {
      return begin.reject(err as Error)
    }
    return handle.call(begin)
  }
  Object.defineProperty(query, TARGETS, { value: targets })
  return targets
}

/** The target of a `BEGIN`, `COMMIT`, `ROLLBACK` or `SAVEPOINT` of postgres.js 4's own: it sends each through a handler
 *  of its own, which takes our queries too, as the scopes refuse any by then. */
function transactionTarget({ handler }: Query): Target | undefined {
  const transaction = transactions.getStore()
  // Another client's.
  if (!transaction || handler.options !== transaction.pool.options) return undefined
  const { pool } = transaction
  const unsafe: PostgresJs['unsafe'] = (text, args) => Object.assign(pool.unsafe(text, args), { handler })
  return { ...transaction, sql: { unsafe, reserve: pool.reserve } }
}

function tracked({ running }: Target, statement: Promise<void>): Promise<void> {
  running.add(statement)
  return statement.finally(() => running.delete(statement))
}
