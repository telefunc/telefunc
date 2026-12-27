export { capturePg, pgConnectionTarget }
export type { PgPool, PgClient }

// slopzero-ignore edge-top-level-node-import: Workers have it with `nodejs_compat`, which Postgres drivers need
import { AsyncResource } from 'node:async_hooks'
import type { Rows } from '../../core/vocabulary.js'
import { runFollowUps, sendOrFail, settleUnavailable } from '../../engine/followUps.js'
import type { FollowUp, LiveDatabase, Reservation, AppStatement } from '../../engine/liveDatabase.js'
import { assert, assertUsage } from '../../util/assert.js'
import { processWide } from '../../util/processWide.js'
import { inOneTransaction, sendWithBeforeCommit } from './beforeCommit.js'
import { hiddenNames, keepHiddenValues, takeHiddenFields, takeHiddenValues } from '../hiddenColumns.js'
import { answered, plannedToSend } from './pgAsync.js'
import { Turns } from '../turns.js'

// The parts of `pg` (node-postgres) used here, so that `pg` stays the app's dependency.
type PgQueryConfig = {
  text: string
  values?: unknown[]
  name?: string
  rowMode?: 'array'
  [RESERVATION]?: Reservation
  [key: string]: unknown
}
type PgResult = { rows: unknown[]; fields: { name: string }[]; command?: string; [key: string]: unknown }
/** `pg`'s `Result` class: it parses a row's text values with the type parsers it was given. */
type PgResultClass = new (
  rowMode: 'array' | undefined,
  types: unknown,
) => PgResult & { addFields(fields: unknown[]): void; parseRow(row: unknown[]): unknown; addRow(row: unknown): void }
/** A read's result for the identical reads that joined it: its values as text, and the type parsers of the client it
 *  ran on, for the callers that don't bring their own. */
type SharedPgResult = { result: PgResult; types: unknown }
type PgCallback = (err: Error | null, result?: PgResult | PgResult[]) => void
type PgClient = {
  query: (...args: any[]) => any
  /** `end`: its connection closed. */
  on?(event: 'end', listener: () => void): unknown
  /** Where it connects, as `pg` resolved its configuration: the connection string, else its options, `PG*` variables,
   *  defaults. */
  connectionParameters?: { host: string; port: number }
  /** What it starts its session with: user, database, `options` (`-c role=…`), application name, timeouts. */
  getStartupConf?: () => Record<string, string>
}
/** A client checked out of a `pg.Pool`, until it calls `release()`. */
type CheckedOut = PgClient & { release: (err?: Error | boolean) => void }
type PgPool = {
  /** `acquire`: a client is about to be given to a caller, after `connect` when it's new. */
  on(event: 'connect' | 'acquire', listener: (client: PgClient) => void): unknown
  prependListener?(event: 'connect', listener: (client: PgClient) => void): unknown
  connect: (callback?: (...args: any[]) => void) => any
  query: (...args: any[]) => any
  totalCount: number
  idleCount: number
  /** The class of the clients it opens, given `options`. */
  Client?: new (
    options: unknown,
  ) => PgClient
  /** `onConnect`: the app's setup of each client it opens, before the `connect` event. */
  options?: { onConnect?(client: PgClient): unknown }
}
/** A `pg-cursor` (Prisma reads and writes through one), or another object `pg` submits. */
type Submittable = {
  submit: (connection: unknown) => void
  text: string
  values?: unknown[]
  name?: string
  /** Without `callback`, returns a promise of the rows. */
  read?: (count: number, callback?: (err: Error | null, rows: unknown[], result: unknown) => void) => unknown
  close?: (callback?: (err?: Error) => void) => unknown
  /** Its result as `pg` fills it, row by row: `pg` parses each row by its fields. */
  _result?: { fields: { name: string }[] }
  /** Emits `row` with each row and the result, and `end` with the result (`pg-cursor` is an `EventEmitter`). */
  emit?: (event: string | symbol, ...args: unknown[]) => boolean
  handleError?: (err: Error, connection?: unknown) => void
  /** Its statement ran to its end: every row it returns was received. */
  handleCommandComplete?: (message: unknown) => void
  handleReadyForQuery?: (connection: unknown) => void
}

const CAPTURED = Symbol.for('@telefunc/live/captured')
/** On a query config `pool.query()` passes to the client it gets: the read it reserved. */
const RESERVATION = Symbol('reservation')
/** Type parsers that keep each value's text: a shared read's callers each parse it their own way. */
const AS_TEXT = { getTypeParser: () => (text: string) => text }
/** How many rows of ours a cursor reads at once when the app's statement returns none. */
const HIDDEN_BATCH = 256
/** The follow-up queries of ours a client still runs, one after the other; settles once they all ended. */
const followingUp = new WeakMap<PgClient, Promise<void>>()
/** The pools and the clients of no pool captured, numbered (`rowFormOf()`). */
const owners = processWide('pgOwners', () => ({ numbers: new WeakMap<object, number>(), count: 0 }))

/** Captures every statement of a `pg.Pool` (each of its clients) or a `pg.Client`. */
function capturePg(database: PgPool | PgClient, live: LiveDatabase): void {
  assertUsage(
    !isPgPool(database) || database.totalCount === database.idleCount,
    'Wrap the database while none of the connections of its pg.Pool is in use: await the queries before, and release its clients.',
  )
  const rowForm = rowFormOf(database)
  if (!isPgPool(database)) return captureClient(database, live, rowForm)
  // Before the app's setup of the client, which may change its session: `onConnect`, then `connect` listeners.
  const attach = (client: PgClient) => {
    if (CAPTURED in client) return
    captureClient(client, live, rowForm)
    live.pooled(client, database, 'own')
    client.on?.('end', () => live.connectionEnded(client))
  }
  if (database.prependListener) database.prependListener('connect', attach)
  else database.on('connect', attach)
  // The clients it opened before.
  database.on('acquire', attach)
  const options = database.options
  const onConnect = options?.onConnect
  if (options && typeof onConnect === 'function')
    options.onConnect = (client) => {
      attach(client)
      return onConnect.call(options, client)
    }
  checkOutForCaller(database)
  shareReadsBeforeConnecting(database, live, rowForm)
}

function isPgPool(database: PgPool | PgClient): database is PgPool {
  return 'totalCount' in database
}

/** What `database` connects to, and how its sessions start. A pool tells through a client it would open, not
 *  connected. */
function pgConnectionTarget(database: PgPool | PgClient): string | undefined {
  const client = isPgPool(database) ? database.Client && new database.Client(database.options) : database
  const parameters = client?.connectionParameters
  const startup = client?.getStartupConf?.()
  return parameters && startup && `${parameters.host}:${parameters.port} ${JSON.stringify(startup)}`
}

/** A live read sent with `pool.query()` joins an identical one before waiting for a connection: N clients refetching
 *  one query wait for one connection, not N. */
function shareReadsBeforeConnecting(pool: PgPool, live: LiveDatabase, rowForm: string): void {
  const query = pool.query.bind(pool)
  pool.query = (...args: unknown[]) => {
    const [config, values, callback] = args
    const queryConfig = typeof config === 'string' ? { text: config } : (config as PgQueryConfig)
    const shared =
      !isSubmittable(config) &&
      isShareable(queryConfig) &&
      live.reserveRead(pool, queryConfig.text, Array.isArray(values) ? values : (queryConfig.values ?? []), rowForm)
    if (!shared) return query(...args)
    const done = typeof values === 'function' ? (values as PgCallback) : (callback as PgCallback | undefined)
    const own = { ...queryConfig, ...(Array.isArray(values) ? { values } : {}) }
    if (shared.kind === 'joined')
      return answer(
        joinedResult(shared.joined, own, () => query(own)),
        done,
      )
    const result = query({ ...own, [RESERVATION]: shared.reservation }) as Promise<PgResult>
    // Failed before the client ran it (no connection): the reads that joined run their own.
    result.catch(() => shared.reservation.failed())
    return answer(result, done)
  }
}

/** The leader's result for a read that joined it, or the read's own when the leader failed. */
async function joinedResult(
  joined: Promise<{ result: unknown } | undefined>,
  config: PgQueryConfig,
  own: () => Promise<PgResult>,
): Promise<PgResult> {
  const leader = await joined
  return leader ? parsedFor(leader.result as SharedPgResult, config) : await own()
}

function answer(result: Promise<PgResult | PgResult[]>, callback: PgCallback | undefined) {
  if (!callback) return result
  void callBack(result, callback)
  return undefined
}

/** Calls `callback` once, with the error of `result` or its rows: an error `callback` throws isn't passed to it. */
async function callBack(result: Promise<PgResult | PgResult[]>, callback: PgCallback): Promise<void> {
  let rows: PgResult | PgResult[]
  try {
    rows = await result
  } catch (err) {
    callback(err as Error)
    return
  }
  callback(null, rows)
}

/** How the reads of a pool, or of a client of no pool, return rows. Each parses values its own way (`types`,
 *  `setTypeParser()` on its clients): a read shares the text values of its result only with reads of the same one,
 *  which each parse them with the leading client's parsers (`parsedFor()`). */
function rowFormOf(owner: PgPool | PgClient): string {
  let number = owners.numbers.get(owner)
  if (number === undefined) owners.numbers.set(owner, (number = owners.count++))
  return `pg:${number}`
}

/** Whether a query asks for nothing but its rows, in a form `parsedFor()` reproduces: not binary values, say. */
function isShareable(config: PgQueryConfig): boolean {
  const known = ['text', 'values', 'name', 'rowMode', 'types']
  return Object.keys(config).every((key) => known.includes(key))
}

/** A shared read's result as `config` asks for it: parsed by `pg`'s own `Result`, as the caller's query would have. */
function parsedFor({ result, types }: SharedPgResult, config: PgQueryConfig): PgResult {
  const Result = result.constructor as PgResultClass
  const own = new Result(config.rowMode, config.types ?? types)
  own.addFields(result.fields)
  for (const row of result.rows as unknown[][]) own.addRow(own.parseRow(row))
  return Object.assign(own, { command: result.command, rowCount: result.rowCount, oid: result.oid })
}

/**
 * A waiting `connect(callback)` (each `pool.query()` makes one) is called back in the caller's context, not that of
 * whoever frees a client: else its statements would run in that caller's telefunction call, and its reads would be
 * watched for the wrong client. And the client goes back to the pool only once our follow-up queries ended, so that
 * no one else's query is sent while one of ours runs.
 */
function checkOutForCaller(pool: PgPool): void {
  const connect = pool.connect.bind(pool)
  const checkOut = async () => releasedAfterFollowUps(await connect())
  pool.connect = (callback) => {
    if (!callback) return checkOut()
    return connect(
      AsyncResource.bind((err: Error | undefined, client: CheckedOut | undefined, release: unknown) => {
        if (!client) return callback(err, client, release)
        releasedAfterFollowUps(client)
        callback(err, client, client.release)
      }),
    )
  }
}

/** Makes the `release()` the pool gave `client` for this checkout wait for our follow-up queries. */
function releasedAfterFollowUps(client: CheckedOut): CheckedOut {
  const release = client.release
  client.release = (err) => {
    const pending = followingUp.get(client)
    if (!pending) return release(err)
    void releaseAfter(pending)
    async function releaseAfter(pending: Promise<void>) {
      await pending
      release(err)
    }
  }
  return client
}

function captureClient(client: PgClient, live: LiveDatabase, rowForm: string): void {
  if (CAPTURED in client) return
  Object.defineProperty(client, CAPTURED, { value: true, configurable: true })
  const query = client.query.bind(client)
  const turns = new Turns()
  /** Loads the schema unless known, through this client. */
  const ready = () => live.ready(client, arrays)
  /** Once our follow-up queries ended and the schema is known: what the caller sends next comes after both. */
  const free = async () => {
    await followingUp.get(client)
    await ready()
  }
  client.query = (config: unknown, values?: unknown, callback?: PgCallback) => {
    if (isSubmittable(config)) return submit(config)
    if (typeof values === 'function') {
      callback = values as PgCallback
      values = undefined
    }
    const { [RESERVATION]: reservation, ...queryConfig }: PgQueryConfig =
      typeof config === 'string' ? { text: config } : { ...(config as PgQueryConfig) }
    if (Array.isArray(values)) queryConfig.values = values
    return answer(
      turns.take(client, (planned) => run(queryConfig, reservation, planned)),
      callback,
    )
  }

  async function run(
    queryConfig: PgQueryConfig,
    reservation: Reservation | undefined,
    planned: (statement: AppStatement) => void,
  ): Promise<PgResult | PgResult[]> {
    await free()
    // Its steps run on this client, in this turn: nothing the caller sends next comes between them.
    const steps = !queryConfig.values?.length && live.split(queryConfig.text, 'oneTransaction')
    if (steps)
      return inOneTransaction(
        live,
        client,
        steps,
        (text) => run({ ...queryConfig, text }, undefined, () => {}) as Promise<PgResult>,
      )
    // A read reserved before it had a connection is planned once: kept or failed then, not planned again.
    let reserved = reservation
    const plan = () => {
      const statement = live.statementFor(client, queryConfig.text, queryConfig.values ?? [], {
        sharing: isShareable(queryConfig) ? { rowForm, reservation: reserved } : undefined,
      })
      reserved = undefined
      return statement
    }
    const toSend = await plannedToSend(plan, arrays, ready)
    if (toSend.kind === 'joined') return parsedFor(toSend.result as SharedPgResult, queryConfig)
    const { statement } = toSend
    const leads = statement.sharing?.kind === 'leads'
    const config = leads ? { ...queryConfig, rowMode: 'array' as const, types: AS_TEXT } : queryConfig
    const send = () => {
      const sending = query(sent(config, statement))
      // Queued on the client: what the caller sends next may be queued after it.
      planned(statement)
      return sending
    }
    const result: PgResult | PgResult[] = await sendOrFail(statement, () =>
      sendWithBeforeCommit(statement, send, arrays),
    )
    // Several statements in one text: nothing was rewritten.
    if (Array.isArray(result)) {
      settleUnavailable(statement.succeeded([]))
      return result
    }
    const hidden = takeHiddenFields(result.fields, statement)
    queueFollowUps(
      statement.succeeded(takeHiddenValues(result.rows, hidden, config.rowMode === 'array'), result.command),
    )
    if (!statement.returnsRows) result.rows.length = 0
    if (!leads) return result
    // Text values, parsed by each caller: nothing they parse is shared.
    const shared: SharedPgResult = { result, types: client }
    answered(statement, shared, () => shared)
    return parsedFor(shared, queryConfig)
  }

  /** Sent one after the other, after those still running, and before anything the caller sends next (`free()`): the
   *  caller's result doesn't wait for them. */
  function queueFollowUps(followUps: FollowUp[]): void {
    if (followUps.length === 0) return
    const previous = followingUp.get(client)
    const running = sendInOrder()
    followingUp.set(client, running)
    async function sendInOrder() {
      await previous
      // One at a time: pg 9 takes no query while two are waiting.
      for (const followUp of followUps) await runFollowUps([followUp], arrays)
      // None were queued after these: what the caller sends next waits for nothing.
      if (followingUp.get(client) === running) followingUp.delete(client)
    }
  }

  /** Sends a query of ours: its rows, as arrays of text. */
  async function arrays(text: string, values: unknown[] = []): Promise<Rows> {
    return ((await query({ text, values, rowMode: 'array' })) as PgResult).rows as Rows
  }

  function submit(submittable: Submittable): Submittable {
    const observer = observe(submittable)
    // Wrapped now: the caller may read before the statement is planned, and rows only come after.
    const cursor = isCursor(submittable) ? captureCursor(submittable, observer) : undefined
    const send = async () => {
      const values = submittable.values ?? []
      if (!cursor) {
        // Rows reach the caller as events (an event-based `pg.Query`): run as written, nothing to strip.
        settleWhenDone(observer, live.statementFor(client, submittable.text, values, { rewrite: false }))
        return query(submittable)
      }
      // Closed before it was sent: it runs nothing.
      if (cursor.cancelled()) return
      const toSend = await plannedToSend(() => live.statementFor(client, submittable.text, values), arrays, ready)
      // Planned without sharing, it joins no read.
      const { statement } = toSend as Extract<typeof toSend, { kind: 'send' }>
      if (statement.text !== submittable.text) {
        submittable.text = statement.text
        submittable.name = undefined
      }
      if (cursor.begin(statement)) return query(submittable)
    }
    void turns.take(client, () => sendInTurn(submittable, send, cursor?.settled ?? observer.done))
    return submittable
  }

  /** Sends `submittable` with `send`; its turn ends once its statement `settled`. */
  async function sendInTurn(
    submittable: Submittable,
    send: () => Promise<unknown>,
    settled: Promise<void>,
  ): Promise<void> {
    try {
      // A `pg-cursor` queues reads until it is submitted.
      await free()
      await send()
    } catch (err) {
      return submittable.handleError?.(err as Error)
    }
    await settled
  }

  /** Tells `statement` how a submittable that isn't a cursor ended: the client is ready for the next query once it did,
   *  after it failed when it failed. */
  function settleWhenDone(observer: Observer, statement: AppStatement): void {
    let failed = false
    observer.failed = () => {
      failed = true
      settleUnavailable(statement.failed())
    }
    observer.ready = () => {
      if (!failed) queueFollowUps(statement.succeeded([]))
    }
  }

  /** Strips the hidden columns from the rows of a cursor before any reaches the caller, by its `row` events, and from
   *  the result its reads and events give. Returns how to give it its statement (`begin()`: whether to send it), whether
   *  it was closed before it was sent with nothing to read (`cancelled()`), and when the statement settled: once the
   *  client is ready for the next query after its last rows, its close or its failure; at once when cancelled. */
  function captureCursor(cursor: Cursor, observer: Observer): CapturedCursor {
    const close = cursor.close.bind(cursor)
    const emit = cursor.emit.bind(cursor)
    const commandComplete = cursor.handleCommandComplete.bind(cursor)
    let statement: AppStatement | undefined
    let hidden: string[] = []
    let hiddenRows: Rows | undefined = []
    let visible: (result: PgResult) => PgResult = (result) => result
    /** Postgres runs a write to its end on the first read, and gives its rows a batch at a time: closed before its
     *  last ones, the rows it changed are unknown. */
    let rowsRead: 'none' | 'some' | 'all' = 'none'
    /** The rows Postgres returned: when the app's statement returns none (`oursOnly`), one for each row it wrote. */
    let returned = 0
    let oursOnly = false
    let sent = false
    let cancelled = false
    let ended: (() => void) | undefined
    const settled = new Promise<void>((resolve) => (ended = resolve))
    /** The reads asked before the statement was planned: asked of `pg` once it tells how many rows each gets at once. */
    let unplanned: (() => void)[] = []
    const readUnplanned = () => {
      const reads = unplanned
      unplanned = []
      for (const readBatch of reads) readBatch()
    }
    const settle = (err?: Error | null) => {
      if (!ended) return
      ended()
      ended = undefined
      // Failed before it was planned: `pg` fails the reads asked.
      readUnplanned()
      if (!sent) return
      // Sent once planned.
      assert(statement)
      if (err) return settleUnavailable(statement.failed())
      queueFollowUps(statement.succeeded(rowsRead === 'some' ? undefined : hiddenRows))
    }
    const resultOf = (result: unknown) => (result === cursor._result ? visible(result as PgResult) : result)
    // Each row comes as an event first, before any read gives it: the hidden values are taken there.
    cursor.emit = (event, ...args) => {
      if (event === 'row') {
        if (rowsRead === 'none') rowsRead = 'some'
        returned++
        // Past the limit they aren't kept: a cursor reads rows a batch at a time to keep memory low.
        hiddenRows = keepHiddenValues([args[0]], hidden, Array.isArray(args[0]), hiddenRows)
        // The app's statement returns no rows: only ours do.
        assert(statement)
        return statement.returnsRows && emit('row', args[0], resultOf(args[1]))
      }
      if (event === 'end') return emit('end', resultOf(args[0]))
      return emit(event, ...args)
    }
    cursor.handleCommandComplete = (message) => {
      rowsRead = 'all'
      commandComplete(message)
    }
    /** The reads asked whose rows haven't come, and the closes asked after them before the cursor was sent or while
     *  they read a write to its end: one close is sent once their rows came. */
    let reading = 0
    let closesAfterReads: ((err?: Error) => void)[] = []
    const finishRead = () => {
      reading--
      if (reading > 0 || closesAfterReads.length === 0) return
      const closes = closesAfterReads
      closesAfterReads = []
      close((err) => {
        for (const closed of closes) closed(err)
      })
    }
    const read = cursor.read.bind(cursor)
    cursor.read = (count, callback) => {
      if (!callback)
        return new Promise((resolve, reject) => cursor.read(count, (err, rows) => (err ? reject(err) : resolve(rows))))
      reading++
      const delivered = (err: Error | null, rows: unknown[], result: unknown) => {
        // Its rows are all ours: read on to the write's end, else the app's empty batch would look like the end.
        if (!err && rows.length > 0 && rowsRead !== 'all' && oursOnly) return read(HIDDEN_BATCH, delivered)
        finishRead()
        if (err) return callback(err, rows, result)
        // A read asked before the statement was planned gets its rows only once it was.
        assert(statement)
        callback(null, statement.returnsRows ? rows : [], resultOf(result))
      }
      // Rows all ours come a batch of ours at a time, however many the app asked for (`0`: all of them).
      const readBatch = () => read(oursOnly ? HIDDEN_BATCH : count, delivered)
      if (statement) return readBatch()
      unplanned.push(readBatch)
    }
    cursor.close = (callback) => {
      if (!callback)
        return new Promise<void>((resolve, reject) => cursor.close((err) => (err ? reject(err) : resolve())))
      // Before it was sent, or while a write returning no rows is read to its end, it closes once those reads ended.
      if (reading > 0 && (!sent || oursOnly)) {
        closesAfterReads.push(callback)
        return
      }
      if (sent) return close(callback)
      // Closed before it was sent, with nothing to read: it never is, and `pg`'s close calls back at once.
      cancelled = true
      settle()
      return close(callback)
    }
    observer.failed = settle
    observer.ready = settle
    const begin = (s: AppStatement) => {
      statement = s
      oursOnly = !s.returnsRows
      hidden = hiddenNames(s)
      visible = visibleResult(s, () => returned)
      readUnplanned()
      // Closed while it was planned: not sent, it changed nothing.
      if (cancelled) queueFollowUps(s.succeeded([]))
      else sent = true
      return sent
    }
    return { begin, cancelled: () => cancelled, settled }
  }
}

/** How a cursor's result reaches its caller: its own when the statement adds no column; else its own properties as
 *  `pg` fills them, copied at each delivery, with one list of fields without the hidden ones, and neither fields nor
 *  rows when the app's statement returns none: its count, once it ended, is then the rows it wrote (`returned`), which
 *  Postgres counts for the last batch only. */
function visibleResult(statement: AppStatement, returned: () => number): (result: PgResult) => PgResult {
  if (statement.hiddenColumns === 0 && statement.returnsRows) return (result) => result
  let visible: PgResult | undefined
  let fields: PgResult['fields'] | undefined
  return (result) => {
    visible ??= Object.create(Object.getPrototypeOf(result)) as PgResult
    fields ??= statement.returnsRows ? result.fields.slice(0, result.fields.length - statement.hiddenColumns) : []
    const ended = result.rowCount !== null
    return Object.assign(
      visible,
      result,
      { fields },
      !statement.returnsRows && { rows: [], ...(ended && { rowCount: returned() }) },
    )
  }
}

/** A cursor as `captureCursor()` gives it its statement. */
type CapturedCursor = { begin: (statement: AppStatement) => boolean; cancelled: () => boolean; settled: Promise<void> }

/** How the client is done with a submittable, as its handlers tell: `failed` when it failed, `ready` once the client
 *  is ready for the next query (after `failed` when it failed); `done` settles at either. */
type Observer = { done: Promise<void>; failed?: (err: Error) => void; ready?: () => void }

/** Observes `submittable`, through its handlers, wrapped once. */
function observe(submittable: Submittable): Observer {
  const { handleReadyForQuery, handleError } = submittable
  let settle = () => {}
  const observer: Observer = { done: new Promise((resolve) => (settle = resolve)) }
  submittable.handleError = (err, connection) => {
    observer.failed?.(err)
    settle()
    handleError?.call(submittable, err, connection)
  }
  submittable.handleReadyForQuery = (connection) => {
    observer.ready?.()
    settle()
    handleReadyForQuery?.call(submittable, connection)
  }
  return observer
}

function sent(config: PgQueryConfig, statement: AppStatement): PgQueryConfig {
  if (statement.text === config.text) return config
  const rewritten = { ...config, text: statement.text }
  // Unnamed: a connection ties a prepared statement's name to one text, and ours changes with what live reads watch. A
  // name also asks for the extended protocol, which binary results need.
  return config.name ? { ...rewritten, name: undefined, queryMode: 'extended' } : rewritten
}

type Cursor = Submittable & Required<Pick<Submittable, 'read' | 'close' | 'emit' | 'handleCommandComplete'>>

function isCursor(submittable: Submittable): submittable is Cursor {
  const { read, close, emit, handleCommandComplete } = submittable
  return [read, close, emit, handleCommandComplete].every((method) => typeof method === 'function')
}

function isSubmittable(value: unknown): value is Submittable {
  return typeof value === 'object' && value !== null && typeof (value as Submittable).submit === 'function'
}
