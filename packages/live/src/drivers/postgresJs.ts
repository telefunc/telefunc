export { capturePostgresJs, isPostgresJs, postgresJsConnectionTarget }
export type { PostgresJsClient }

import { HIDDEN_PREFIX, type Rows } from '../core/vocabulary.js'
import { runFollowUps, settleUnavailable } from '../engine/followUps.js'
import type { LiveDatabase, AppStatement } from '../engine/liveDatabase.js'
import { copyRows } from '../engine/sharedReads.js'
import { assert } from '../util/assert.js'
import { processWide } from '../util/processWide.js'
import { inOneTransaction, sendWithBeforeCommit } from './beforeCommit.js'
import { takeHiddenFields, takeHiddenValues } from './hiddenColumns.js'
import { answered, plannedToSend } from './pgAsync.js'
import { Turns } from './turns.js'

// The parts of postgres.js used here, so that `postgres` stays the app's dependency.
type PostgresJs = {
  unsafe(text: string, args?: unknown[]): Query
  begin(...args: unknown[]): Promise<unknown>
  reserve(): Promise<PostgresJs & { release(): void }>
  /** As postgres.js resolved them: the connection string, else its options, `PG*` variables, defaults. `connection`:
   *  the settings its sessions start with besides user and database (`search_path`, `application_name`, …). */
  options: {
    max: number
    user: string
    host: string[]
    port: number[]
    database: string
    connection: Record<string, unknown>
    /** Called when one of its connections closed, before another one opens in its place. */
    onclose?: (connection: number) => void
  }
}
/** A postgres.js `sql` as the app types it: postgres.js's own types leave out the parts of a query used here. */
type PostgresJsClient = {
  unsafe(text: string): PromiseLike<unknown>
  begin(...args: any[]): Promise<unknown>
  reserve(): Promise<unknown>
  options: PostgresJs['options']
}
/** A connection `reserve()` took from the pool. */
type Reserved = Awaited<ReturnType<PostgresJs['reserve']>>
/** A scope `begin()` and `savepoint()` give their callback: statements on the transaction's connection. */
type Scope = PostgresJs & { savepoint(...args: unknown[]): Promise<unknown> }
type Result = unknown[] & { columns?: { name: string }[] | null; command?: string; count?: number | null }
/** postgres.js runs a query when it is first awaited: `handle()` sends it through `handler`, its connection's queue. */
type Query = Promise<Result> & {
  handler: (query: Query) => void
  strings: readonly string[]
  args: unknown[]
  tagged: boolean
  /** The text sent and its parameters, once built. */
  string?: string
  parameters?: unknown[]
  executed: boolean
  isRaw?: boolean | 'values'
  cursorFn?: unknown
  forEachFn?: unknown
  onlyDescribe?: boolean
  streaming?: boolean
  /** `onexecute`: set on the `BEGIN` of `sql.begin()`, which gives its transaction the connection it runs on.
   *  `simple`: sent by the simple protocol, which takes several statements. */
  options: { onexecute?: unknown; simple?: boolean }
  /** Set by the promise's executor, and replaced by the capture while the statement runs: a function, not a method. */
  resolve: (result: Result) => void
  reject: (err: Error) => void
  handle(): Promise<void>
  values(): Query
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
}

/** How many postgres.js clients were captured: each is numbered, its transactions and reserved connections with it. Two
 *  clients may turn rows into results apart (`transform`, `types`): their reads share no result. */
const clients = processWide('postgresJsClients', () => ({ count: 0 }))
const TARGETS = Symbol.for('@telefunc/live/postgresJsTargets')
/** A statement of a text of several, run in its text's turn (`runSteps()`). */
const STEP = Symbol('step')
/** A query of ours: it runs as written. */
const OURS = Symbol.for('@telefunc/live/ours')

function isPostgresJs(database: object): database is PostgresJs {
  return typeof database === 'function' && 'unsafe' in database && 'begin' in database
}

/** What `sql` connects to, and how its sessions start. */
function postgresJsConnectionTarget({ options }: PostgresJs): string {
  const { host, port, user, database, connection } = options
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
  }
  targets.set(handlerOf(sql), target)
  const { onclose } = sql.options
  sql.options.onclose = (id) => {
    if (target.connection) live.session(target.connection).replaced()
    onclose?.(id)
  }

  const begin = sql.begin.bind(sql)
  sql.begin = async (...args) => {
    // Its `BEGIN` is planned in the callback, before a statement of it would load the catalog.
    await whenReady(live, sql, target.connection ?? {})
    const callback = args.pop() as (scope: Scope) => unknown
    return begin(...args, (scope: Scope) => {
      const transaction = { savepoints: 0 }
      const session = live.session(transaction)
      if (target.connection) session.sharesConnection(live.session(target.connection))
      session.begin()
      captureScope(scope, transaction, target, targets)
      return callback(scope)
    })
  }
  const reserve = sql.reserve.bind(sql)
  sql.reserve = async () => {
    const reserved = await reserve()
    if (target.connection) live.session(reserved).sharesConnection(live.session(target.connection))
    targets.set(handlerOf(reserved), { ...target, sql: reserved, connection: reserved, shared: false })
    return reserved
  }
}

/** `client`: the target of the client whose transaction `scope` is part of. */
function captureScope(
  scope: Scope,
  transaction: { savepoints: number },
  client: Target,
  targets: WeakMap<object, Target>,
): void {
  const { live } = client
  targets.set(handlerOf(scope), { ...client, sql: scope, connection: transaction, shared: false })
  const savepoint = scope.savepoint.bind(scope)
  scope.savepoint = (...args) => {
    const callback = args.pop() as (inner: Scope) => unknown
    // postgres.js names its savepoint and sends it before the callback: ours stands for it.
    const name = `${HIDDEN_PREFIX}${transaction.savepoints++}`
    live.session(transaction).savepoint(name)
    const done = savepoint(...args, (inner: Scope) => {
      captureScope(inner, transaction, client, targets)
      return callback(inner)
    })
    done.catch(() => live.session(transaction).rollbackTo(name))
    return done
  }
}

/** Patches the `Query` class of this copy of postgres.js once; returns the handlers whose queries are captured. */
function captureQueries(query: Query): WeakMap<object, Target> {
  const known = Reflect.get(query, TARGETS) as WeakMap<object, Target> | undefined
  if (known) return known
  const targets = new WeakMap<object, Target>()
  const turns = new Turns()
  const handle = query.handle
  query.handle = function (this: Query) {
    const target = targets.get(this.handler)
    // `sql.begin()`'s `BEGIN` goes through `sql`, before its transaction has a connection: the transaction records it.
    if (!target || this.executed || OURS in this || this.options.onexecute) return handle.call(this)
    this.executed = true
    const { connection } = target
    return connection && !(STEP in this)
      ? turns.take(connection, (planned) => run(this, target, planned))
      : run(this, target)
  }
  Object.defineProperty(query, TARGETS, { value: targets })
  return targets
}

/** `planned` is told each statement it queues on its connection. */
async function run(query: Query, target: Target, planned: (statement: AppStatement) => void = () => {}): Promise<void> {
  const { live, sql, pool, client, connection = {}, shared } = target
  let { resolve, reject } = query
  // Which connection of a larger pool a statement runs on isn't told: the same one after a transaction or a reserved
  // connection ends, or another one.
  live.pooled(connection, pool, pool.options.max === 1 ? 'own' : 'any')
  // As postgres.js does: `.values()` and the like are called before it runs.
  await Promise.resolve()
  // The connection of the pool the statement runs on once it needs one: the one its role is asked on, or the one of its
  // transaction of ours. It goes back to the pool once our queries after the statement ended.
  let reserved: Reserved | undefined
  const ready = () => whenReady(live, reserved ?? sql, connection)
  try {
    await ready()
  } catch (err) {
    return reject(err as Error)
  }
  const known = textOf(query)
  const steps = known && query.options.simple && live.split(known.text, 'oneTransaction')
  if (steps) return runSteps(query, steps, { live, sql, pool, client, connection, shared })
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
    reject(err as Error)
  } finally {
    reserved?.release()
  }

  /** Sends the statement, with our queries before and after it; a template with helpers (no `statement`) once built. */
  async function send(statement: AppStatement | undefined): Promise<void> {
    const opaque = known ? undefined : live.statementWithTextLater(connection)
    const sent = () => {
      if (statement) return statement
      assert(opaque)
      return opaque.sent(query.string ?? '', query.parameters ?? [])
    }
    const ownAnswer = new Promise<Result>((resolveAnswered, rejectAnswered) => {
      const answer = (result: Result) => resolveAnswered(withoutHoles(result))
      // A cursor's iterator sets its own for each batch: the last ones get the answer.
      Object.defineProperties(query, {
        resolve: { configurable: true, get: () => answer, set: (next: typeof resolve) => (resolve = next) },
        reject: { configurable: true, get: () => rejectAnswered, set: (next: typeof reject) => (reject = next) },
      })
    })
    let result: Result
    try {
      if (statement?.beforeCommit?.ownTransaction && shared) await reserve()
      const on = reserved ?? sql
      result = await sendWithBeforeCommit(
        statement || {},
        () => {
          query.handler(query)
          // Queued on its connection: what the caller sends next may be queued after it.
          if (statement) planned(statement)
          return ownAnswer
        },
        oursOn(on),
      )
    } catch (err) {
      settleUnavailable(sent().failed())
      return reject(err as Error)
    }
    const done = sent()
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
}

/** Loads what capturing needs, through a query of ours on `sql`, the client of `connection`, unless loaded. */
async function whenReady(live: LiveDatabase, sql: PostgresJs, connection: object): Promise<void> {
  if (live.isReady()) return
  await live.ready(connection, async (text) => {
    const [row] = await oursOn(sql)(text)
    assert(row)
    const [catalog] = row
    assert(typeof catalog === 'string')
    return catalog
  })
}

function rewritten(
  query: Query,
  known: { text: string; args: unknown[] },
  { live, connection, client }: { live: LiveDatabase; connection: object; client: number },
) {
  // Rows reach the caller other than as the result: can't strip what the statement would add.
  const asWritten = Boolean(query.cursorFn || query.forEachFn || query.onlyDescribe || query.streaming)
  // A client's rows come as its `transform` and `types` make them.
  const sharing = asWritten ? undefined : { rowForm: `postgres.js:${client}:${query.isRaw || 'object'}` }
  const statement = live.statementFor(connection, known.text, known.args, { rewrite: !asWritten, sharing })
  if (statement.text !== known.text) {
    query.strings = [statement.text]
    query.args = known.args
    query.tagged = false
  }
  return statement
}

/** The text of a query and its parameters, unless a template's helpers build part of it. */
function textOf(query: Query): { text: string; args: unknown[] } | undefined {
  if (!query.tagged) {
    const [text] = query.strings
    assert(text !== undefined)
    return { text, args: query.args }
  }
  if (query.args.some(isFragment)) return undefined
  return { text: query.strings.reduce((text, part, i) => `${text}$${i}${part}`), args: query.args }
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
  try {
    if (shared) reserved = await sql.reserve()
    const on = reserved ?? sql
    const target = shared ? on : connection
    assert(target)
    const results = await inOneTransaction(live, target, steps, (text) => {
      const step = on.unsafe(text)
      Object.defineProperty(step, STEP, { value: true })
      return step
    })
    query.resolve(asOneText(results))
  } catch (err) {
    query.reject(err as Error)
  } finally {
    reserved?.release()
  }
}

/** The results of a text's statements as postgres.js gives them: a new result for each statement with rows after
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
  // `.raw()` rows hold buffers.
  return values.map((row) => row.map((v) => (v === null || typeof v === 'string' ? v : String(v))))
}

const ARRAY_INDEX = /^\d+$/

/** A copy of a result for a read that joined this one: postgres.js's own array, with its `count`, `columns`, …;
 *  `undefined` when its rows can't be copied. */
function copyResult(result: Result): Result | undefined {
  const rows = copyRows(result)
  if (!rows) return undefined
  const copy = new (result.constructor as new () => Result)()
  for (const row of rows) copy.push(row)
  for (const key of Object.getOwnPropertyNames(result)) {
    if (key !== 'length' && !ARRAY_INDEX.test(key)) Reflect.set(copy, key, Reflect.get(result, key))
  }
  return copy
}

/** Sends a query of ours on `sql`: its rows, as arrays of text. */
function oursOn(sql: PostgresJs): (text: string, values?: unknown[]) => Promise<Rows> {
  return async (text, values) => withoutHoles(await ours(sql, text, values)) as unknown[] as Rows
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
  const query = sql.unsafe(text, values).values()
  Object.defineProperty(query, OURS, { value: true })
  return query
}

function handlerOf(sql: PostgresJs): Query['handler'] {
  return sql.unsafe('').handler
}
