export { capturePostgresJs, isPostgresJs, postgresJsConnectionTarget }
export type { PostgresJsClient }

// slopzero-ignore edge-top-level-node-import: Workers have it with `nodejs_compat`, which Postgres drivers need
import { AsyncLocalStorage } from 'node:async_hooks'
import type { Writable } from 'node:stream'
import { raceTimeout } from 'telefunc/__internal'
import { HIDDEN_PREFIX, type Rows } from '../core/vocabulary.js'
import { runFollowUps, settleUnavailable } from '../engine/followUps.js'
import type { LiveDatabase, AppStatement } from '../engine/liveDatabase.js'
import { copyRows } from '../engine/sharedReads.js'
import { assert } from '../util/assert.js'
import { processWide } from '../util/processWide.js'
import { closedConnection, inOneTransaction, sendWithBeforeCommit } from './beforeCommit.js'
import { takeHiddenFields, takeHiddenValues } from './hiddenColumns.js'
import { answered, plannedToSend } from './pgAsync.js'
import { Turns } from './turns.js'

// The parts of postgres.js used here, so that `postgres` stays the app's dependency.
type PostgresJs = {
  unsafe(text: string, args?: unknown[]): Query
  file(...args: unknown[]): Query
  begin(...args: unknown[]): Promise<unknown>
  reserve(): Promise<PostgresJs & { release(): void }>
  end(options?: { timeout?: number | null }): Promise<void>
  /** As postgres.js resolved them: the connection string, else its options, `PG*` variables, defaults. `connection`:
   *  the settings its sessions start with besides user and database (`search_path`, `application_name`, …). */
  options: {
    max: number
    user: string | (() => unknown)
    host: string[]
    port: number[]
    database: string | null
    connection: Record<string, unknown>
    transform: { column: { from?: (name: string) => string }; value: { from?: FromValue } }
    /** Called when one of its connections closed, before another one opens in its place. */
    onclose?: (connection: number, error: Error) => void
  }
}
type FromValue = (value: unknown, column: { name: string }) => unknown
/** A postgres.js `sql` as the app types it: postgres.js's own types leave out the parts of a query used here. */
type PostgresJsClient = {
  unsafe(text: string): PromiseLike<unknown>
  begin(...args: any[]): Promise<unknown>
  reserve(): Promise<unknown>
  options: Omit<PostgresJs['options'], 'transform'>
}
/** A connection `reserve()` took from the pool. */
type Reserved = Awaited<ReturnType<PostgresJs['reserve']>>
/** A scope `begin()` and `savepoint()` give their callback: statements on the transaction's connection. `begin()`, on
 *  postgres.js 4, is a savepoint. */
type Scope = PostgresJs & Record<'savepoint' | 'begin', (...args: unknown[]) => Promise<unknown>>
type Result = unknown[] & { columns?: { name: string }[] | null; command?: string; count?: number | null }
/** postgres.js runs a query when it is first awaited: `handle()` sends it through `handler`, its connection's queue. */
type Query = Promise<Result> & {
  handler: ((query: Query) => void) & { options?: PostgresJs['options'] }
  strings: readonly string[]
  args: unknown[]
  tagged: boolean
  /** The text sent and its parameters, once built: on postgres.js 3, then on 4 (`null` before). */
  string?: string
  parameters?: unknown[]
  built?: { text: string; values: unknown[] } | null
  executed: boolean
  cancelled?: unknown
  isRaw?: boolean | 'values'
  cursorFn?: unknown
  forEachFn?: unknown
  onlyDescribe?: boolean
  streaming?: boolean
  /** postgres.js 4: the queries of a `sql.batch()`, `.transform(false)`, and `.parsers()`. */
  parts?: Query[]
  untransformed?: boolean
  ownParsers?: unknown
  /** `onexecute`: set on the `BEGIN` of `sql.begin()`, which gives its transaction the connection it runs on.
   *  `simple`: sent by the simple protocol, which takes several statements. */
  options: { onexecute?: unknown; simple?: boolean }
  /** Replaced by the capture while the statement runs. */
  resolve(result: Result | Result[]): void
  reject(err: Error): void
  handle(): Promise<void>
  /** postgres.js 4: calls `handler`, traced. */
  run?(): void
  cancel(): unknown
  /** postgres.js 3: what `cancel()` calls. */
  canceller?: ((query: Query) => Promise<void>) | null
  raw(): Query
}

/** How the queries of one handler are captured: the database, the client (`clients`) and its pool (`pool`), and the
 *  connection they run on (`undefined`: any connection of the pool, a new one for each statement). `shared`: other
 *  callers' statements may run on it between ours (a pool's connections): a transaction of ours reserves a connection
 *  first. */
type Target = {
  live: LiveDatabase
  sql: PostgresJs
  pool: PostgresJs
  client: number
  connection: object | undefined
  shared: boolean
  /** The statements of the client still running, with our queries after them. */
  running: Set<Promise<void>>
}

/** How many postgres.js clients were captured: each is numbered, its transactions and reserved connections with it. Two
 *  clients may turn rows into results apart (`transform`, `types`): their reads share no result. */
const clients = processWide('postgresJsClients', () => ({ count: 0 }))
const turns = processWide('postgresJsTurns', () => new Turns())
/** The transaction whose `sql.begin()` is running. */
const transactions = processWide('postgresJsTransactions', () => new AsyncLocalStorage<Target>())
const TARGETS = Symbol.for('@telefunc/live/postgresJsTargets')
/** A statement of a text of several, run in its turn (`runSteps()`). */
const STEP = Symbol('step')
/** A query of ours: it runs as written. */
const OURS = Symbol.for('@telefunc/live/ours')

function isPostgresJs(database: object): database is PostgresJs {
  return typeof database === 'function' && 'unsafe' in database && 'begin' in database
}

/** What `sql` connects to, and how its sessions start; `undefined` when a function names its user. */
function postgresJsConnectionTarget({ options }: PostgresJs): string | undefined {
  const { host, port, user, database, connection } = options
  if (typeof user === 'function') return undefined
  return `${host.join(',')}:${port.join(',')} ${JSON.stringify({ user, database, ...connection })}`
}

/** Captures every statement of a postgres.js `sql`: its own, and those of its transactions and reserved connections. */
function capturePostgresJs(sql: PostgresJs, live: LiveDatabase): void {
  const targets = captureQueries(Object.getPrototypeOf(sql.unsafe('')))
  // With one connection, a `BEGIN` sent through `sql` holds for the statements after it.
  const target: Target = {
    live,
    sql,
    pool: sql,
    client: clients.count++,
    connection: sql.options.max === 1 ? sql : undefined,
    shared: true,
    running: new Set(),
  }
  captureOn(sql, target, targets)
  const end = sql.end.bind(sql)
  sql.end = async ({ timeout = null } = {}) => {
    // postgres.js runs what was sent before: ours may not have reached it yet.
    const ran = Promise.all(target.running)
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
  exemptHiddenColumns(sql.options)
  const { onclose } = sql.options
  sql.options.onclose = (id, error) => {
    if (target.connection) live.session(target.connection).replaced()
    onclose?.(id, error)
  }

  const begin = sql.begin.bind(sql)
  sql.begin = (...args) => {
    const callback = args.pop() as ScopeCallback
    const connection = { savepoints: 0 }
    const session = live.session(connection)
    if (target.connection) session.sharesConnection(live.session(target.connection))
    const transaction = { ...target, connection, shared: false }
    return transactions.run(transaction, () =>
      begin(...args, (scope: Scope) => {
        session.begin()
        return runScope(scope, callback, transaction, targets)
      }),
    )
  }
  const reserve = sql.reserve.bind(sql)
  sql.reserve = () => {
    const reserving = reserve()
    // Before the caller gets it.
    void captureReserved(reserving)
    return reserving
  }
  async function captureReserved(reserving: Promise<Reserved>): Promise<void> {
    let reserved: Reserved
    try {
      reserved = await reserving
    } catch {
      return
    }
    if (target.connection) live.session(reserved).sharesConnection(live.session(target.connection))
    captureOn(reserved, { ...target, sql: reserved, connection: reserved, shared: false }, targets)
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

/** The client's `transform` is for the app's columns: ours keep their names, and their values as Postgres sent them. */
function exemptHiddenColumns({ transform: { column, value } }: PostgresJs['options']): void {
  const { from: fromName } = column
  const { from: fromValue } = value
  if (fromName) column.from = (name) => (name.startsWith(HIDDEN_PREFIX) ? name : fromName(name))
  if (fromValue) value.from = (v, of) => (of.name.startsWith(HIDDEN_PREFIX) ? v : fromValue(v, of))
}

type ScopeCallback = (scope: Scope) => unknown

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
    return await (Array.isArray(result) ? Promise.all(result) : result)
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
    return tracked(
      target,
      connection && !(STEP in this)
        ? turns.take(connection, (planned) => run(this, target, planned))
        : run(this, target),
    )
  }
  async function beginOnceReady(begin: Query, { live, connection = {}, sql, shared }: Target): Promise<void> {
    try {
      await live.ready(connection, oursOn(sql), shared)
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
  return { ...transaction, sql: { ...pool, unsafe } }
}

function tracked({ running }: Target, statement: Promise<void>): Promise<void> {
  running.add(statement)
  return statement.finally(() => running.delete(statement))
}

/** `planned` is told each statement it queues on its connection. */
async function run(query: Query, target: Target, planned: (statement: AppStatement) => void = () => {}): Promise<void> {
  const { live, sql, pool, client, connection = {}, shared } = target
  const { resolve, reject, send: sendHeld } = held(query)
  // Which connection of a larger pool a statement runs on isn't told: the same one after a transaction or a reserved
  // connection ends, or another one.
  live.pooled(connection, pool, pool.options.max === 1 ? 'own' : 'any')
  // As postgres.js does: `.values()` and the like are called before it runs.
  await Promise.resolve()
  // The connection of the pool the statement runs on once it needs one: the one its role is asked on, or the one of its
  // transaction of ours. It goes back to the pool once our queries after the statement ended, unless it closed:
  // postgres.js 3 would take it for an open one.
  let reserved: Reserved | undefined
  const failed = (err: unknown) => {
    if (closedConnection(err)) reserved = undefined
    reject(err)
  }
  /** Loads what capturing needs, unless loaded. */
  const ready = () => live.ready(connection, oursOn(reserved ?? sql), shared && !reserved)
  try {
    await ready()
  } catch (err) {
    return reject(err)
  }
  const batch = batchOf(query, live)
  if (batch) return sendBatch(batch)
  const known = query.parts ? undefined : textOf(query)
  const steps = known && query.options.simple && live.split(known.text, 'oneTransaction')
  if (steps) return runSteps(query, steps, target)
  const reserve = async () => {
    reserved ??= await sql.reserve()
    query.handler = handlerOf(reserved)
    return reserved
  }
  // A connection of a pool whose connections may have different settings answers for itself only.
  const asks = async (text: string, values: unknown[]) =>
    oursOn(shared && !live.session(connection).answersAsOthers() ? await reserve() : sql)(text, values)
  try {
    const plan = known && (() => rewritten(query, known, { live, connection, client }))
    const toSend = plan && (await plannedToSend(plan, asks, ready))
    if (toSend?.kind === 'joined') return resolve(toSend.result as Result)
    await send(toSend?.statement)
  } catch (err) {
    failed(err)
  } finally {
    reserved?.release()
  }

  /** Sends the statement, with our queries before and after it; a template with helpers or a file (no `statement`) once
   *  its text is known. */
  async function send(statement: AppStatement | undefined): Promise<void> {
    const opaque = known ? undefined : live.statementWithTextLater(connection)
    const sent = () => {
      if (statement) return statement
      assert(opaque)
      const { text, values } = builtOf(query)
      return opaque.sent(text, values)
    }
    let result: Result
    try {
      if (statement?.beforeCommit?.ownTransaction && shared) await reserve()
      const on = reserved ?? sql
      result = await sendWithBeforeCommit(
        statement || {},
        () => {
          const answer = sendHeld(withoutHoles)
          // Queued on its connection: what the caller sends next may be queued after it.
          if (statement) planned(statement)
          return answer
        },
        oursOn(on),
      )
    } catch (err) {
      settleUnavailable(sent().failed())
      return failed(err)
    }
    const done = sent()
    if (isCopyIn(result)) {
      const copied = copyEnd(result, done, oursOn(reserved ?? sql))
      resolve(result)
      if (reserved) await copied
      return
    }
    const followUps = runFollowUps(
      done.succeeded(takeHidden(query, result, done), result.command),
      oursOn(reserved ?? sql),
    )
    // A connection someone holds is released once they ended: the caller's may be as soon as it has the result.
    if (!shared) await followUps
    answered(done, result, copyResult)
    resolve(result)
    if (reserved) await followUps
  }

  /** Sends a `sql.batch()` as postgres.js does, in one round trip. */
  async function sendBatch(parts: Batch): Promise<void> {
    const statements = parts.map(({ part, known }) => rewritten(part, known, { live, connection }))
    let results: Result[] = []
    let hidden: Rows[]
    try {
      hidden = await sendHeld((answer: Result[]) => {
        results = answer
        // At once: its queries' own promises already have the same results.
        return parts.map(({ part }, i) => {
          const [result, statement] = [answer[i], statements[i]]
          assert(result && statement)
          return takeHidden(part, result, statement)
        })
      })
    } catch (err) {
      for (const statement of statements) settleUnavailable(statement.failed())
      return reject(err)
    }
    const next = statements.flatMap((statement, i) => statement.succeeded(hidden[i], results[i]?.command))
    const followUps = runFollowUps(next, oursOn(sql))
    if (!shared) await followUps
    resolve(results)
  }
}

/** The app's `query`, from when it ran until it is given to postgres.js by `send()`: the answer comes to us, as `taken`
 *  makes it, and `resolve()` and `reject()` give the app its own. */
function held(query: Query) {
  let [resolve, reject] = [query.resolve.bind(query), query.reject.bind(query)]
  return {
    resolve: (result: Result | Result[]) => resolve(result),
    reject: (err: unknown) => reject(err as Error),
    send<A extends Result | Result[], T>(taken: (answer: A) => T): Promise<T> {
      throwIfCancelled(query)
      const answer = new Promise<T>((resolveTaken, rejectTaken) => {
        const take = (result: A) => resolveTaken(taken(result))
        // On postgres.js 3 and 4.0, a cursor's iterator sets its own for each batch: the last ones get the answer.
        Object.defineProperties(query, {
          resolve: { configurable: true, get: () => take, set: (next: typeof resolve) => (resolve = next) },
          reject: { configurable: true, get: () => rejectTaken, set: (next: typeof reject) => (reject = next) },
        })
      })
      if (query.run) query.run()
      else query.handler(query)
      return answer
    },
  }
}

type Batch = { part: Query; known: { text: string; args: unknown[] } }[]

/** The queries of a `sql.batch()` when each only reads or writes rows, so that all can be planned before it is sent. */
function batchOf({ parts }: Query, live: LiveDatabase): Batch | undefined {
  if (!parts) return undefined
  const batch: Batch = []
  for (const part of parts) {
    const known = textOf(part)
    if (!known || !live.split(known.text, 'independent')) return undefined
    batch.push({ part, known })
  }
  return batch
}

/** The stream a `copy … from stdin` answers with, which takes its rows. */
function isCopyIn(result: Result | Writable): result is Result & Writable {
  return 'writableFinished' in result
}

/** Tells `statement` how its copy ended: its rows are written once `stream` finishes. */
function copyEnd(stream: Writable, statement: AppStatement, rows: ReturnType<typeof oursOn>): Promise<void> {
  return new Promise((ended) => {
    stream.once('finish', () => ended(runFollowUps(statement.succeeded(undefined), rows)))
    stream.once('close', () => {
      if (!stream.writableFinished) settleUnavailable(statement.failed())
      ended()
    })
  })
}

/** postgres.js looks for a cancel once a statement reaches it. */
function throwIfCancelled({ cancelled }: Query): void {
  if (cancelled) throw Object.assign(new Error('canceling statement due to user request'), { code: '57014' })
}

function rewritten(
  query: Query,
  known: { text: string; args: unknown[] },
  { live, connection, client }: { live: LiveDatabase; connection: object; client?: number },
) {
  // Rows reach the caller other than as the result, or parsed its own way: can't strip what the statement would add.
  const asWritten = Boolean(
    query.cursorFn || query.forEachFn || query.onlyDescribe || query.streaming || query.ownParsers,
  )
  // A client's rows come as its `transform` and `types` make them.
  const form = `${query.isRaw || 'object'}${query.untransformed ? ':untransformed' : ''}`
  const sharing = asWritten || client === undefined ? undefined : { rowForm: `postgres.js:${client}:${form}` }
  const statement = live.statementFor(connection, known.text, known.args, { rewrite: !asWritten, sharing })
  if (statement.text !== known.text) {
    query.strings = [statement.text]
    query.args = known.args
    query.tagged = false
  }
  return statement
}

/** The text of a query and its parameters, unless a template's helpers build part of it, or a file has it. */
function textOf(query: Query): { text: string; args: unknown[] } | undefined {
  if (query.strings.length === 0) return undefined
  if (!query.tagged) {
    const [text] = query.strings
    assert(text !== undefined)
    return { text, args: query.args }
  }
  if (query.args.some(isFragment)) return undefined
  return { text: query.strings.reduce((text, part, i) => `${text}$${i}${part}`), args: query.args }
}

/** The text sent and its parameters; none when it couldn't be built. A batch's is that of its queries. */
function builtOf(query: Query): { text: string; values: unknown[] } {
  if (query.parts) return { text: query.parts.map((part) => builtOf(part).text).join(';\n'), values: [] }
  if (query.built) return query.built
  // On postgres.js 4, reading `parameters` builds it.
  return query.string === undefined ? { text: '', values: [] } : { text: query.string, values: query.parameters ?? [] }
}

/** `sql(identifier)`, `sql(rows)`, a nested `sql`…``: part of the text rather than a value. */
function isFragment(value: unknown): boolean {
  const first = Array.isArray(value) ? value[0] : value
  return typeof first === 'object' && first !== null && 'then' in first && !('type' in first)
}

/** A text of several statements, run one by one (`inOneTransaction()`) on one connection: one reserved from the pool
 *  when it's shared. */
async function runSteps(query: Query, steps: string[], { live, sql, connection, shared }: Target): Promise<void> {
  let reserved: Reserved | undefined
  let running: Query | undefined
  let cancelling: unknown
  query.cancel = async () => {
    query.cancelled = true
    cancelling ??= running && cancelSent(running)
    await cancelling
  }
  try {
    if (shared) reserved = await sql.reserve()
    const on = reserved ?? sql
    const target = shared ? on : connection
    assert(target)
    throwIfCancelled(query)
    // Stopped between two statements, a transaction of the app's would keep the first ones.
    const stoppable = !live.session(target).isOpen()
    const results = await inOneTransaction(live, target, steps, async (step) => {
      if (stoppable && step !== 'ROLLBACK') throwIfCancelled(query)
      // postgres.js 3 cancels over another connection: arriving late, it would stop the `ROLLBACK`.
      if (step === 'ROLLBACK') await Promise.allSettled([cancelling])
      const sent = on.unsafe(step)
      Object.defineProperty(sent, STEP, { value: true })
      running = sent
      try {
        return await sent
      } finally {
        running = undefined
      }
    })
    // On postgres.js 4, one result for each statement.
    query.resolve(query.built === undefined ? asOneText(results) : results)
  } catch (err) {
    if (closedConnection(err)) reserved = undefined
    query.reject(err as Error)
  } finally {
    reserved?.release()
  }
}

/** Resolves once the cancel reached the server: postgres.js 3's own `cancel()` doesn't tell. */
function cancelSent(query: Query): unknown {
  if (query.canceller) return query.canceller(query)
  return query.cancel()
}

/** The results of a text's statements as postgres.js 3 gives them: a new result for each statement with rows after
 *  another; one without rows sets its command and count on the result before it. A captured write's result keeps an
 *  empty list of columns once its hidden ones are taken. */
function asOneText(results: Result[]): Result {
  const [first, ...rest] = results
  assert(first)
  const merged = [first]
  let last = first
  for (const result of rest) {
    if (result.columns?.length) {
      merged.push(result)
      last = result
    } else Object.assign(last, { command: result.command, count: result.count })
  }
  return (merged.length === 1 ? merged[0] : merged) as Result
}

function takeHidden(query: Query, result: Result, statement: AppStatement): Rows {
  if (statement.hiddenColumns === 0 || !Array.isArray(result)) return []
  // The columns array is the prepared statement's own: the next run parses rows by it.
  const columns = [...(result.columns ?? [])]
  const hidden = takeHiddenFields(columns, statement)
  result.columns = columns
  const values = takeHiddenValues(result, hidden, Boolean(query.isRaw))
  if (!statement.returnsRows) result.length = 0
  return asText(values)
}

/** Rows with each value as text: `.raw()` ones hold buffers. */
function asText(rows: unknown[][]): Rows {
  return rows.map((row) => row.map((v) => (v === null || typeof v === 'string' ? v : String(v))))
}

/** A copy of a result for a read that joined this one: postgres.js's own array, with its `count`, `columns`, …;
 *  `undefined` when its rows can't be copied. */
function copyResult(result: Result): Result | undefined {
  const rows = copyRows(result)
  if (!rows) return undefined
  const copy = new (result.constructor as new () => Result)()
  for (const row of rows) copy.push(row)
  for (const key of ['count', 'state', 'command', 'columns', 'statement'])
    Reflect.set(copy, key, Reflect.get(result, key))
  return copy
}

/** Sends a query of ours on `sql`: its rows, as arrays of text. */
function oursOn(sql: PostgresJs): (text: string, values?: unknown[]) => Promise<Rows> {
  return async (text, values) => asText(withoutHoles(await ours(sql, text, values)) as unknown[][])
}

// TODO: remove once postgres.js 3 is no longer supported (https://github.com/porsager/postgres/issues/1181).
/** After a statement that failed among its rows, postgres.js 3 gives the next one on its connection a result that
 *  starts with as many holes. */
function withoutHoles(result: Result): Result {
  // A `COPY` gives a stream.
  if (!Array.isArray(result)) return result
  const first = result.findIndex((_, i) => i in result)
  if (first > 0) result.splice(0, first)
  return result
}

function ours(sql: PostgresJs, text: string, values: unknown[] = []): Query {
  // The client's `types` and `transform.value` don't apply to raw rows.
  const query = sql.unsafe(text, values).raw()
  Object.defineProperty(query, OURS, { value: true })
  return query
}

function handlerOf(sql: PostgresJs): Query['handler'] {
  return sql.unsafe('').handler
}
