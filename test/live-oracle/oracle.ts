// Differential oracle for @telefunc/live: after every write, each live read is run again; a result that changed
// without an invalidation is a miss (exit 1). Extra invalidations (refetches that return the same result) are reported.
// Then bursts of writes run faster than the subscribers refetch, each subscriber refetching through `Refetcher` as a
// client does: once a burst settles, a subscriber whose rows aren't the current ones is a miss too. Each shape has a
// twin subscriber with the same arguments, so that identical reads run at once and share. Half the subscribers watch a
// `derived()` value of their rows: at the end, no rows they read may still be held (exit 1). The twins derive it with a
// second copy of the package, as an app with two versions installed does.
//
// Run by hand (no CI job does), in this folder, once `pnpm run build` ran at the root:
//
//   ORM=drizzle|kysely|prisma DB=pglite|pg PG=17|18 PG_PORT=<port> PG_DATABASE=postgres SEED=1 STEPS=300
//   CHURN=1 SERVERS=2 ROLES=1 SHAPES=byUser,recent DRIVER=pg|postgres-js|postgres-js-3 node --expose-gc oracle.ts
//
// ORM=prisma runs on DB=pg and DB=node.
// DB=sqlite (ORM=drizzle or kysely): better-sqlite3, in memory, with the SQLite lane's own tables (sqliteSchema.ts).
// DB=bun (ORM=drizzle, run by `bun oracle.ts`): bun:sqlite instead. DB=d1 (ORM=drizzle): miniflare's D1.
// DB=node (ORM=prisma): Prisma 8 on node:sqlite, which opens its own connections on a file.
// DB=libsql (ORM=drizzle): a local libSQL client on a file, whose pool runs each statement on any of its connections.
//
// DRIVER=postgres-js (with ORM=drizzle DB=pg): postgres.js 4 instead of `pg`; postgres-js-3: postgres.js 3. PG=18 adds
// the writes in Postgres 18's syntax. ROLES=1 adds writes by roles that can't read the table they write, or only some
// of its rows.
//
// A PG_DATABASE of another locale checks how text compares there, e.g. one made by
// `createdb -T template0 --locale-provider=icu --icu-locale=tr-TR turkish`.
//
// SERVERS=2 (pooled Postgres): the live reads are on one server, the writes on another, connected by a transport that
// delivers out of order and twice.
//
// A telefunction call is simulated by running the read with a call context, as telefunc's server does, and the
// `Live` it returns is watched as the response sending it does.

import assert from 'node:assert'
import { AsyncLocalStorage } from 'node:async_hooks'
import { PGlite } from '@electric-sql/pglite'
import pg from 'pg'
import postgres from 'postgres'
import postgres3 from 'postgres3'
import { createDrizzle } from './orms/drizzle.ts'
import { createDrizzleSqlite } from './orms/drizzleSqlite.ts'
import { createKysely } from './orms/kysely.ts'
import { createKyselySqlite } from './orms/kyselySqlite.ts'
import { createPrisma } from './orms/prisma.ts'
import { createPrismaSqlite } from './orms/prismaSqlite.ts'
import type { OrmDriver, ReadArgs, WriteArgs } from './orms/types.ts'
import { roles, seed, USERS } from './schema.ts'
import { SKIPPED, Unexpected } from './orms/rollBack.ts'
import { sqliteSeed } from './sqliteSchema.ts'
import { arrayOf, SPELLED_COLUMNS, spell } from './spellings.ts'
import { derived, type LiveCell } from '../../packages/live/dist/live/live.js'
import { getGlobalObject } from '../../packages/telefunc/dist/utils/getGlobalObject.js'
import { isPromise } from '../../packages/telefunc/dist/utils/isPromise.js'
// The same file under another URL: a module of its own, as a second copy of the package is.
const SECOND_COPY = '../../packages/live/dist/live/live.js?second-copy'
const secondCopy = (await import(SECOND_COPY)) as { derived: typeof derived }
import { readLive } from '../../packages/live/dist/engine/liveQuery.js'
import { Refetcher } from '../../packages/live/dist/live/refetcher.js'
import { staleSignals } from '../../packages/live/dist/live/staleSignals.js'

const ORM = process.env.ORM ?? 'drizzle'
const DB = process.env.DB ?? 'pglite'
const DRIVER = process.env.DRIVER ?? 'pg'
const ORMS: Record<string, string[]> = {
  pg: ['drizzle', 'kysely', 'prisma'],
  pglite: ['drizzle', 'kysely'],
  sqlite: ['drizzle', 'kysely'],
  bun: ['drizzle'],
  d1: ['drizzle'],
  libsql: ['drizzle'],
  node: ['prisma'],
}
assert(ORMS[DB]?.includes(ORM), `ORM=${ORM} doesn't run on DB=${DB}. Its ORMs: ${ORMS[DB]?.join(', ')}.`)
const SEED = Number(process.env.SEED ?? 1)
const STEPS = Number(process.env.STEPS ?? 300)
/** SQLite, which runs each statement as it's called. */
const SQLITE = DB === 'sqlite' || DB === 'bun' || DB === 'd1' || DB === 'node' || DB === 'libsql'
const ONE_CONNECTION = DB === 'pglite' || SQLITE
const CHURN = process.env.CHURN === '1' && !ONE_CONNECTION
const VERBOSE = process.env.VERBOSE === '1'
const SERVERS = ONE_CONNECTION ? 1 : Number(process.env.SERVERS ?? 1)
const SHAPES = process.env.SHAPES?.split(',')
/** A role that can't read `todos` whole writes too (`restrictedInsert`), from halfway. */
const WITH_ROLES = process.env.ROLES === '1'
const BURSTS = 10
const BURST_WRITES = 20
/** Short, so that bursts outlast it: the signals arriving within it merge. */
const BURST_WINDOW = 30
/** How long a refetch's response takes to reach the client, in ms. */
const RESPONSE_TRIP = 10
const gc = global.gc ?? (globalThis as { Bun?: { gc(full: boolean): void } }).Bun?.gc.bind(null, true)
if (!gc) throw new Error('Run the oracle with node --expose-gc: it checks that derived() holds no rows.')

const REQUEST_CONTEXT = Symbol.for('telefunc.requestContext')

const random = mulberry32(SEED)
const pick = <T>(items: readonly T[]): T => {
  const item = items[Math.floor(random() * items.length)]
  assert(item !== undefined)
  return item
}
/** The transport's own: how it delivers changes nothing the run picks. */
const deliveryRandom = mulberry32((SEED ^ 0x9e3779b9) >>> 0)

// ── Database and ORM ──

/** A `BroadcastTransport` between the two servers of this process that delivers late, out of order, and some messages
 *  twice. */
class UnreliableTransport {
  private readonly listeners = new Map<
    string,
    Set<(serialized: string, info: { seq: number; timestamp: number }) => void>
  >()
  private readonly seqs = new Map<string, number>()
  listen(key: string, onMessage: (serialized: string, info: { seq: number; timestamp: number }) => void) {
    const keyed = this.listeners.get(key) ?? new Set()
    this.listeners.set(key, keyed.add(onMessage))
    return () => keyed.delete(onMessage)
  }
  send(key: string, serialized: string) {
    const info = { seq: (this.seqs.get(key) ?? 0) + 1, timestamp: Date.now() }
    this.seqs.set(key, info.seq)
    const deliver = () => this.listeners.get(key)?.forEach((onMessage) => onMessage(serialized, info))
    // Two turns at most, so that a step's checks run after every delivery.
    setImmediate(deliveryRandom() < 0.3 ? () => setImmediate(deliver) : deliver)
    if (deliveryRandom() < 0.1) setImmediate(deliver)
    return info
  }
  listenBinary(): () => void {
    throw new Error('Unused')
  }
  sendBinary(): never {
    throw new Error('Unused')
  }
}

const store = getGlobalObject<{ asyncStore: AsyncLocalStorage<object> }>('context/context.ts', () => ({
  asyncStore: new AsyncLocalStorage(),
})).asyncStore

// A racing read's rows reach the app 10 ms late, so that the write racing it can commit after the read's snapshot
// and be announced before the read's result is known.
const LATE = Symbol('late')
// Queries not answered yet. A live read whose shape has a `state` query settles after it, so its invalidation can
// come that much later than the write's commit: the check waits for it.
let inFlight = 0
// Its overloads as one: the patch passes each call on as it came.
const client: { query(...args: unknown[]): unknown } = pg.Client.prototype
const pgQuery = client.query
client.query = function (this: pg.Client, ...args: unknown[]) {
  const result = pgQuery.apply(this, args)
  if (!isPromise(result)) return result
  const late = (store.getStore() as Record<symbol, unknown> | undefined)?.[LATE]
  inFlight++
  return result
    .then(async (rows) => {
      if (late) await new Promise((resolve) => setTimeout(resolve, 10))
      return rows
    })
    .finally(() => inFlight--)
}

/** The same for postgres.js, on its query class: after `liveDrizzle()` patched it, so that a late read reaches
 *  `@telefunc/live` late too. */
function countQueries(sql: postgres.Sql): void {
  const prototype = Object.getPrototypeOf(sql.unsafe(''))
  const handle = prototype.handle
  prototype.handle = function (this: any) {
    if (this.executed) return handle.call(this)
    const handled = handle.call(this)
    inFlight++
    const answered = () => inFlight--
    Promise.prototype.then.call(this, answered, answered)
    if ((store.getStore() as Record<symbol, unknown> | undefined)?.[LATE]) {
      const handler = this.handler
      const late = (query: any) => {
        const resolve = query.resolve.bind(query)
        const value = (result: unknown) => setTimeout(() => resolve(result), 10)
        Object.defineProperty(query, 'resolve', { value, writable: true, configurable: true })
        handler(query)
      }
      // postgres.js 4 reads the client's options from it.
      this.handler = Object.assign(late, handler)
    }
    return handled
  }
}

/** Until no query runs and no stale signal waits for its turn (the server holds them back while it is busy). */
async function queriesAnswered(): Promise<void> {
  for (;;) {
    await new Promise((resolve) => setImmediate(resolve))
    if (inFlight > 0) continue
    if (staleSignals['waiting'].length === 0) return
    await new Promise((resolve) => setTimeout(resolve, 5))
  }
}

const { driver, writer, query, close, transactions } = await connect()

/** The driver's read of `shape`. */
function readOf(shape: string): (args: ReadArgs) => Promise<unknown> {
  const read = driver.reads[shape]
  assert(read)
  return read
}

/** A file in a directory of its own, removed when the process exits: a failed run's too. */
async function temporaryFile(name: string): Promise<string> {
  const { mkdtempSync, rmSync } = await import('node:fs')
  const { tmpdir } = await import('node:os')
  const dir = mkdtempSync(`${tmpdir()}/live-oracle-`)
  process.on('exit', () => rmSync(dir, { recursive: true, force: true }))
  return `${dir}/${name}`
}

async function connect(): Promise<{
  driver: OrmDriver
  writer: OrmDriver
  query: (text: string) => Promise<any[]>
  close: () => Promise<void>
  /** better-sqlite3 and bun:sqlite: a transaction function called on an object, natively and through the capture. */
  transactions?: { native: string; wrapped: string }
}> {
  if (DB === 'd1') {
    const { Miniflare } = await import('miniflare')
    const { drizzle } = await import('drizzle-orm/d1')
    const mf = new Miniflare({ modules: true, script: 'export default {}', d1Databases: ['DB'] })
    const binding = await mf.getD1Database('DB')
    // In Node the binding is a stub that can't take properties: a plain object stands for the Worker's `env.DB`.
    const d1 = {
      prepare: (text: string) => binding.prepare(text),
      batch: (statements: any[]) => binding.batch(statements),
      exec: (text: string) => binding.exec(text),
    }
    // `exec()` runs one statement per line.
    const seedLines = sqliteSeed(random)
      .split('\n')
      .filter((line) => !line.trim().startsWith('--'))
    await d1.exec(seedLines.join(' '))
    const driver = createDrizzleSqlite(d1, ({ client, schema }) => drizzle(client, { schema }))
    return {
      driver,
      writer: driver,
      query: async (text) => (await binding.prepare(text).all()).results,
      close: () => mf.dispose(),
    }
  }
  if (DB === 'bun') {
    // @ts-expect-error: bun's own module, which Node's types don't declare.
    const { Database } = await import('bun:sqlite')
    const { drizzle } = await import('drizzle-orm/bun-sqlite')
    const sqlite = new Database(':memory:')
    sqlite.exec(sqliteSeed(random))
    const driver = createDrizzleSqlite(sqlite, drizzle)
    return {
      driver,
      writer: driver,
      query: async (text) => sqlite.prepare(text).all(),
      close: async () => sqlite.close(),
      transactions: transactionsOnAnObject(new Database(':memory:'), sqlite),
    }
  }
  if (DB === 'node') {
    const { DatabaseSync } = await import('node:sqlite')
    const path = await temporaryFile('oracle.db')
    const sqlite = new DatabaseSync(path)
    sqlite.exec(sqliteSeed(random))
    const driver = createPrismaSqlite(path)
    return {
      driver,
      writer: driver,
      query: async (text) => sqlite.prepare(text).all(),
      close: async () => {
        await driver.close()
        sqlite.close()
      },
    }
  }
  if (DB === 'libsql') {
    const { createClient } = await import('@libsql/client')
    const { drizzle } = await import('drizzle-orm/libsql')
    const url = `file:${await temporaryFile('oracle.db')}`
    // The oracle's own client: its queries don't pass through the wrapped one.
    const oracle = createClient({ url })
    await oracle.executeMultiple(sqliteSeed(random))
    const client = createClient({ url })
    const driver = createDrizzleSqlite(client, drizzle, {
      exec: (text) => client.executeMultiple(text),
      named: (text, args) => client.execute({ sql: text, args }),
    })
    return {
      driver,
      writer: driver,
      query: async (text) => (await oracle.execute(text)).rows,
      close: async () => {
        client.close()
        oracle.close()
      },
    }
  }
  if (DB === 'sqlite') {
    const { default: Database } = await import('better-sqlite3')
    const { drizzle } = await import('drizzle-orm/better-sqlite3')
    const sqlite = new Database(':memory:')
    sqlite.exec(sqliteSeed(random))
    sqlite.aggregate('product', { start: 1, step: (product: number, x: number) => product * x })
    const driver =
      ORM === 'kysely'
        ? createKyselySqlite(sqlite)
        : createDrizzleSqlite(sqlite, drizzle, { named: (text, args) => sqlite.prepare(text).run(args), product: true })
    return {
      driver,
      writer: driver,
      query: async (text) => sqlite.prepare(text).all(),
      close: async () => sqlite.close(),
      transactions: transactionsOnAnObject(new Database(':memory:'), sqlite),
    }
  }
  if (DB === 'pglite') {
    const { pglite, driver } = await wrappedPglite()
    if (WITH_ROLES) await pglite.exec(roles(false))
    return {
      driver,
      writer: driver,
      query: async (text) => (await pglite.query(text)).rows,
      close: () => pglite.close(),
    }
  }
  const url = `postgres://postgres:postgres@127.0.0.1:${process.env.PG_PORT}/${process.env.PG_DATABASE ?? 'postgres'}`
  // The writing server: the same database by another host name, so that it has a live database of its own, as a
  // server in another process does (the clients of one database in one process share theirs).
  const writerUrl = url.replace('@127.0.0.1:', '@localhost:')
  const admin = new pg.Client({ connectionString: url })
  await admin.connect()
  await admin.query(seed(random))
  if (WITH_ROLES) await admin.query(roles(true))
  const transport = SERVERS === 2 ? new UnreliableTransport() : undefined
  if (DRIVER === 'postgres-js' || DRIVER === 'postgres-js-3') {
    // One connection on even seeds: a `BEGIN` sent through `sql` then holds for the statements after it.
    const connectSql = (connectionString: string) =>
      (DRIVER === 'postgres-js' ? postgres : postgres3)(connectionString, {
        max: SEED % 2 === 0 ? 1 : 8,
        onnotice: () => {},
      })
    const sql = connectSql(url)
    const writerSql = SERVERS === 2 ? connectSql(writerUrl) : sql
    const driver = createDrizzle(sql, transport)
    countQueries(sql)
    return {
      driver,
      writer: SERVERS === 2 ? createDrizzle(writerSql, transport) : driver,
      query: async (text) => (await admin.query(text)).rows,
      close: async () => {
        await sql.end()
        if (writerSql !== sql) await writerSql.end()
        await admin.end()
      },
    }
  }
  const create = (pool: pg.Pool) => {
    if (ORM === 'prisma') return createPrisma(pool, transport)
    if (ORM === 'kysely') return createKysely(pool, 'pg', transport)
    return createDrizzle(pool, transport)
  }
  const pool = new pg.Pool({ connectionString: url, max: 8 })
  const writerPool = SERVERS === 2 ? new pg.Pool({ connectionString: writerUrl, max: 8 }) : pool
  const driver = create(pool)
  const writer = SERVERS === 2 ? create(writerPool) : driver
  return {
    driver,
    writer,
    query: async (text) => (await admin.query(text)).rows,
    close: async () => {
      await driver.close()
      await pool.end()
      if (writerPool !== pool) await writerPool.end()
      await admin.end()
    },
  }
}

/** A PGlite database wrapped at the moment `SEED` picks: as it is created (the seed then goes through the wrapper),
 *  after it started (its first query is then a live read), or from inside its startup (`SET ROLE`, its first statement
 *  of its own, then `_initArrayTypes()`'s query reaches the wrapper before `waitReady` resolves). */
async function wrappedPglite(): Promise<{ pglite: PGlite; driver: OrmDriver }> {
  const wrap = (pglite: PGlite) => (ORM === 'kysely' ? createKysely(pglite, 'pglite') : createDrizzle(pglite))
  const moment = ['created', 'started', 'starting'][SEED % 3]
  console.log(`# PGlite wrapped when ${moment}`)
  if (moment === 'created') {
    const pglite = new PGlite()
    const driver = wrap(pglite)
    await pglite.exec(seed(random))
    return { pglite, driver }
  }
  if (moment === 'started') {
    const pglite = new PGlite()
    await pglite.exec(seed(random))
    const driver = wrap(pglite)
    // As an app's first telefunction call does, with nothing in between.
    assert(driver.liveRead)
    const first = (await store.run({ [REQUEST_CONTEXT]: { onClose() {} } }, driver.liveRead)) as LiveCell<unknown>
    first.send()
    first.release()
    return { pglite, driver }
  }
  const pglite = new PGlite({ username: 'postgres' })
  const exec = pglite.exec
  let driver: OrmDriver | undefined
  pglite.exec = function (this: PGlite, ...args: Parameters<PGlite['exec']>) {
    pglite.exec = exec
    driver = wrap(pglite)
    return exec.apply(this, args)
  }
  await pglite.waitReady
  await pglite.exec(seed(random))
  // The seed's `exec()` wrapped it, if its startup didn't.
  assert(driver)
  return { pglite, driver }
}

// ── Telefunction calls ──

type Subscriber = {
  shape: string
  args: ReadArgs
  result: string
  invalidated: boolean
  stop: () => void
  /** Watches a value of its rows that this `derived()` derives, and holds the rows' own `Live` weakly. */
  derive?: typeof derived
  rows?: WeakRef<object>
  /** Called when its value goes stale, in the bursts. */
  onStale?: () => void
}

async function subscribe(sub: Subscriber, late = false): Promise<void> {
  sub.stop()
  sub.invalidated = false
  const closing: (() => void)[] = []
  const context: Record<symbol, unknown> = {
    [REQUEST_CONTEXT]: { onClose: (cb: () => void) => closing.push(cb) },
    [LATE]: late,
  }
  // A telefunction is an async function: the query runs (and is awaited) inside its call.
  const rows = (await store.run(context, () =>
    readLive(() => readOf(sub.shape)(sub.args), 'the oracle'),
  )) as LiveCell<unknown>
  const live = sub.derive ? derivedView(sub.derive, sub.shape, rows) : rows
  sub.rows = sub.derive ? new WeakRef(rows) : undefined
  const value = live.send()
  sub.result = sub.derive ? (value as string) : canonical(sub.shape, value)
  const stop = live.onStale(() => {
    sub.invalidated = true
    sub.onStale?.()
  })
  sub.stop = () => {
    stop()
    live.release()
  }
  for (const cb of closing) cb()
}

/** Its own function: a closure keeps every variable its function's closures capture, and `subscribe()`'s outlive it. */
function derivedView(derive: typeof derived, shape: string, rows: LiveCell<unknown>): LiveCell<string> {
  return derive(() => canonical(shape, rows.data)) as LiveCell<string>
}

// ── The run ──

// A shape the driver doesn't read would leave nothing checked, and the run passing.
const unknownShapes = SHAPES?.filter((shape) => !Object.hasOwn(driver.reads, shape)) ?? []
if (unknownShapes.length > 0)
  throw new Error(
    `SHAPES names ${unknownShapes.join(', ')}, which ${ORM} on DB=${DB} doesn't read. Its reads: ${Object.keys(driver.reads).join(', ')}.`,
  )

// Values of the seeded todos in Postgres's text form, for the `spelled*` shapes to spell (not on SQLite).
const seeded = SQLITE
  ? []
  : await query(
      `select ref::text, code::text, priority::text, amount::text, done::text, text,
     (updated_at at time zone 'UTC')::text || '+00' as updated_at from todos`,
    )
const subscribers: Subscriber[] = []
for (const shape of Object.keys(driver.reads).filter((s) => !SHAPES || SHAPES.includes(s))) {
  for (let i = 0; i < 3; i++) {
    const user = 1 + Math.floor(random() * USERS)
    const low = Math.floor(random() * 4)
    const column = pick(SPELLED_COLUMNS)
    const args: ReadArgs = {
      user,
      user2: 1 + ((user + 2) % USERS),
      team: 1 + Math.floor(random() * 3),
      low,
      high: low + 1,
      spellings:
        seeded.length === 0
          ? []
          : [spell(column, pick(seeded)[column], random), spell(column, pick(seeded)[column], random)],
      list: null,
    }
    args.list = random() < 1 / 3 || seeded.length === 0 ? null : arrayOf(args.spellings)
    const derive = i % 2 === 1 ? derived : undefined
    subscribers.push({ shape, args, result: '', invalidated: false, stop: () => {}, derive })
  }
  // The first one's twin: when both refetch at once, one joins the other's read.
  const first = subscribers.at(-3)
  assert(first)
  subscribers.push({ ...first, result: '', invalidated: false, stop: () => {}, derive: secondCopy.derived })
}
// All at once, as clients do: more calls than the pool has connections, so some wait for one.
await Promise.all(subscribers.map((sub) => subscribe(sub)))
// A read calling a volatile function returns something new each run: twins that shared one got the same ticket. Its
// result changes without any write, so it's left out of what follows.
const VOLATILE_SHAPES = ['ticket']
const volatile = subscribers.filter((sub) => VOLATILE_SHAPES.includes(sub.shape))
const sharedVolatile = volatile.filter((sub, i) => volatile.some((other, j) => j !== i && other.result === sub.result))
for (const sub of volatile) {
  sub.stop()
  subscribers.splice(subscribers.indexOf(sub), 1)
}
// No write ran yet: each read holds what it returns alone, unless it shared another read's run (other parameters).
const alone = await Promise.all(subscribers.map((sub) => readOf(sub.shape)(sub.args)))
const misshared = subscribers.filter((sub, i) => sub.result !== canonical(sub.shape, alone[i]))

type Counts = { invalidations: number; changes: number; extra: number; missed: number }
const byShape = new Map<string, Counts>()
const byWrite = new Map<string, Counts>()
const count = (map: Map<string, Counts>, key: string) => {
  const counts = map.get(key) ?? { invalidations: 0, changes: 0, extra: 0, missed: 0 }
  map.set(key, counts)
  return counts
}
const misses: string[] = []
/** Writes in Postgres 18's syntax (`RETURNING WITH (OLD AS …)`): left out on older servers and PGlite. */
const POSTGRES_18_WRITES = ['renamedOld']
/** Writes as another role (`roles()`): only on `ROLES=1` runs. */
const ROLE_WRITES = ['restrictedInsert', 'tenantInsert', 'tenantUpdate', 'tenantUpdateReturning']
/** Writes run in turn at a set step of every run, not picked: the case they make is rare in a random walk. A tag on a
 *  todo whose id no user has, then a user with that id. */
const SCRIPTED_WRITES = new Map([
  [Math.floor(STEPS / 4), 'insertOrphanTag'],
  [Math.floor(STEPS / 4) + 1, 'insertTaggedUser'],
])
const writeNames = Object.keys(driver.writes).filter(
  (name) =>
    (!POSTGRES_18_WRITES.includes(name) || (DB === 'pg' && process.env.PG === '18')) &&
    (!ROLE_WRITES.includes(name) || WITH_ROLES) &&
    ![...SCRIPTED_WRITES.values()].includes(name),
)
/** Writes that roll back all they wrote: no read may change. */
const ROLLED_BACK_WRITES = ['txRollback', 'batchRollback']
/** Each rollback the driver has runs alone at a set step too, from halfway: a burst checks no write's own signals. */
const ISOLATED_ROLLBACKS = new Map(
  ROLLED_BACK_WRITES.filter((name) => writeNames.includes(name)).map(
    (name, i) => [Math.floor(STEPS / 2) + i, name] as const,
  ),
)
/** After one of these, connections may differ (reads no longer share): they start halfway, so that sharing is checked.
 *  `stampRead` calls a function of the app's, which may set anything. */
const SESSION_WRITES = ['setPath', 'notesPath', 'stampRead']
const writesBeforeHalf = writeNames.filter((name) => !SESSION_WRITES.includes(name))

/** How often each write ran, and how often the database refused it for its data. */
const writeRuns = new Map<string, { runs: number; refused: number; skipped: number }>()

/** The counts of `write`, which ran. */
function runsOf(write: string): { runs: number; refused: number; skipped: number } {
  const runs = writeRuns.get(write)
  assert(runs)
  return runs
}

function ran(write: string): void {
  const runs = writeRuns.get(write) ?? { runs: 0, refused: 0, skipped: 0 }
  runs.runs++
  writeRuns.set(write, runs)
}

/** Writes that failed other than by the database's refusal. */
const failedWrites: string[] = []

/** Runs a write: its own failure is `writeFailed()`'s to judge, and only its own. Whether it ran: neither skipped,
 *  refused nor failed. */
async function runWrite(write: string, args: WriteArgs): Promise<boolean> {
  try {
    // A synchronous driver throws at once.
    const run = writer.writes[write]
    assert(run)
    if ((await run(args)) !== SKIPPED) return true
    runsOf(write).skipped++
  } catch (err) {
    writeFailed(write, err)
  }
  return false
}

/** A write the database refused for its data (a deleted row's foreign key) changed nothing. Any other failure fails
 *  the run, once is enough: a syntax error or a missing column is the wrapper's, and a refused privilege is what a
 *  widened role's write would cause. */
function writeFailed(write: string, err: unknown): void {
  const sqlState = sqlStateOf(err)
  if (!(err instanceof Unexpected) && sqlState !== undefined && refusedForData(sqlState, err)) {
    runsOf(write).refused++
    if (VERBOSE) console.log(`write ${write} refused: ${String(err).slice(0, 120)}`)
  } else failedWrites.push(`${write} (SEED=${SEED}, ${sqlState ?? 'no code'}): ${String(err).slice(0, 200)}`)
}

/** A Postgres integrity constraint violation (class 23). */
const CONSTRAINT_VIOLATION = /^23[0-9A-Z]{3}$/
/** SQLite's constraint failure by name, `SQLITE_CONSTRAINT` or one of its extended codes. */
const SQLITE_CONSTRAINT = /^SQLITE_CONSTRAINT(_\w+)?$/
/** SQLite's result code as node:sqlite gives it, a number: `SQLITE_CONSTRAINT` is 19 in its low byte. */
const SQLITE_CODE = /^SQLITE_(\d+)$/
/** A missing required value, by Postgres's SQLSTATE, SQLite's extended code (1299 as a number) or its message. */
const NOT_NULL = /^(23502|SQLITE_CONSTRAINT_NOTNULL|SQLITE_1299)$|NOT NULL constraint failed/

/** Whether the database refused the write for the rows it would write, the only refusal a write expects. No write
 *  leaves out a required value but those written to, which expect that refusal themselves. */
function refusedForData(sqlState: string, err: unknown): boolean {
  if (NOT_NULL.test(sqlState) || NOT_NULL.test(causesOf(err))) return false
  if (CONSTRAINT_VIOLATION.test(sqlState) || SQLITE_CONSTRAINT.test(sqlState)) return true
  const code = SQLITE_CODE.exec(sqlState)
  return code !== null && (Number(code[1]) & 0xff) === 19
}

/** The messages of an error and its causes. */
function causesOf(err: unknown): string {
  const messages: string[] = []
  for (let e = err as { cause?: unknown } | undefined; e; e = e.cause as typeof e) messages.push(String(e))
  return messages.join('\n')
}

/** The database's error code, found along the error's causes: an ORM wraps the driver's error, and so do the writes.
 *  Postgres tells it by an SQLSTATE, SQLite by a `SQLITE_` code, node:sqlite by a number, D1 in its message. */
function sqlStateOf(err: unknown): string | undefined {
  for (let e = err as { code?: unknown; errcode?: unknown; cause?: unknown } | undefined; e; e = e.cause as typeof e) {
    if (typeof e.code === 'string' && /^([0-9A-Z]{5}|SQLITE_\w+)$/.test(e.code)) return e.code
    if (e.code === 'ERR_SQLITE_ERROR' && typeof e.errcode === 'number') return `SQLITE_${e.errcode}`
    const d1 = /D1_ERROR: .*(SQLITE_\w+)/.exec(String(e))
    if (d1) return d1[1]
  }
  return undefined
}

/** How often each write of `ROLLED_BACK_WRITES` ran alone, its reads checked after it. */
const isolatedRollbacks = new Map<string, number>()
/** The reads the last scripted write changes: a user joining the tag on the todo of the first. */
const JOIN_WITNESSES = ['usersByTagTodo', 'taggedNewUsers']
const LAST_SCRIPTED_STEP = Math.max(...SCRIPTED_WRITES.keys())
let joinWitnessed = false
/** Reads a write of `ROLLED_BACK_WRITES` changed. */
const rolledBackChanges: string[] = []
/** Reads a write of `ROLLED_BACK_WRITES` invalidated: it committed nothing, so nothing may be announced. */
const rolledBackInvalidations: string[] = []

/** Shapes counting todos in groups a user's deletion may empty: they race it. */
const EMPTIED_BY_DELETE_USER = ['countByDone', 'busyUsers', 'topPriority']

for (let step = 0; step < STEPS; step++) {
  const write =
    SCRIPTED_WRITES.get(step) ?? ISOLATED_ROLLBACKS.get(step) ?? pick(step < STEPS / 2 ? writesBeforeHalf : writeNames)
  const args = await writeArgs()
  const racing = CHURN && random() < 0.3 ? [pick(subscribers)] : []
  // Committed after one of these reads but before its counts query, it leaves groups the read returned uncounted.
  if (CHURN && write === 'deleteUser')
    racing.push(...subscribers.filter((sub) => EMPTIED_BY_DELETE_USER.includes(sub.shape) && !racing.includes(sub)))
  ran(write)
  const running = runWrite(write, args)
  await Promise.all([...racing.map((sub) => subscribe(sub, true)), running])
  await queriesAnswered()
  // Lets the transport deliver what the write published, then the server tell its clients.
  for (let i = 0; i < 3; i++) await new Promise((resolve) => setImmediate(resolve))
  await queriesAnswered()
  const stale: Subscriber[] = []
  for (const sub of subscribers) {
    const now = canonical(sub.shape, await readOf(sub.shape)(sub.args))
    const changed = now !== sub.result
    for (const counts of [count(byShape, sub.shape), count(byWrite, write)]) {
      if (changed) counts.changes++
      if (sub.invalidated) counts.invalidations++
      if (sub.invalidated && !changed) counts.extra++
      if (changed && !sub.invalidated) counts.missed++
    }
    if (changed && !sub.invalidated) {
      misses.push(
        `step ${step} ${write}(${JSON.stringify(args)}) → ${sub.shape}(${JSON.stringify(sub.args)})\n  before ${sub.result}\n  after  ${now}`,
      )
    }
    if (changed && step === LAST_SCRIPTED_STEP && JOIN_WITNESSES.includes(sub.shape)) joinWitnessed = true
    if (changed && ROLLED_BACK_WRITES.includes(write)) rolledBackChanges.push(`step ${step} ${write} → ${sub.shape}`)
    if (sub.invalidated && ROLLED_BACK_WRITES.includes(write))
      rolledBackInvalidations.push(`step ${step} ${write} → ${sub.shape}`)
    if (changed || sub.invalidated) stale.push(sub)
  }
  if (ROLLED_BACK_WRITES.includes(write) && (await running))
    isolatedRollbacks.set(write, (isolatedRollbacks.get(write) ?? 0) + 1)
  await Promise.all(stale.map((sub) => subscribe(sub)))
}

// ── Bursts ──

let burstMisses = 0
let burstRefetches = 0
let refetching = 0
// A `Refetcher` counts its creation as its first fetch's start: a stale signal right after it waits out the window.
let lastRefetch = performance.now()
/** Refetches `sub` as its client does, the response taking `RESPONSE_TRIP` to arrive. */
async function refetch(sub: Subscriber): Promise<void> {
  burstRefetches++
  refetching++
  lastRefetch = performance.now()
  try {
    await subscribe(sub)
    // A write in the meantime makes the new result stale while the refetch still runs.
    await new Promise((resolve) => setTimeout(resolve, RESPONSE_TRIP))
  } finally {
    refetching--
  }
}
const refetchers = subscribers.map((sub) => {
  const refetcher = new Refetcher(() => refetch(sub), BURST_WINDOW)
  sub.onStale = () => refetcher.stale()
  return refetcher
})
for (let burst = 0; burst < BURSTS; burst++) {
  for (let i = 0; i < BURST_WRITES; i++) {
    const write = pick(writeNames)
    // Prisma's node:sqlite adapter fails a commit while another connection steps a read, without the capture too.
    if (DB === 'node' && write === 'txCommit') await settled()
    const args = await writeArgs()
    ran(write)
    await runWrite(write, args)
  }
  await settled()
  for (const sub of subscribers) {
    const now = canonical(sub.shape, await readOf(sub.shape)(sub.args))
    if (now === sub.result) continue
    burstMisses++
    misses.push(`burst ${burst} → ${sub.shape}(${JSON.stringify(sub.args)})\n  shown  ${sub.result}\n  now    ${now}`)
  }
}
for (const refetcher of refetchers) refetcher.stop()

/** Until no refetch has run for longer than the window: a stale signal merged into a pending one has been fetched. */
async function settled(): Promise<void> {
  await queriesAnswered()
  while (refetching > 0 || performance.now() - lastRefetch < BURST_WINDOW * 3) {
    await new Promise((resolve) => setTimeout(resolve, BURST_WINDOW))
    await queriesAnswered()
  }
}

// ── derived() holds no rows ──

// A `WeakRef` keeps its target until the current job ends.
await new Promise((resolve) => setImmediate(resolve))
gc()
const heldRows = subscribers.filter((sub) => sub.rows?.deref() !== undefined).length

for (const sub of subscribers) sub.stop()
await close()

const total = [...byShape.values()].reduce(
  (a, c) => ({
    invalidations: a.invalidations + c.invalidations,
    changes: a.changes + c.changes,
    extra: a.extra + c.extra,
    missed: a.missed + c.missed,
  }),
  { invalidations: 0, changes: 0, extra: 0, missed: 0 },
)
console.log(
  `# oracle ORM=${ORM} DB=${DB}${process.env.PG_PORT ? ` (port ${process.env.PG_PORT})` : ''} SEED=${SEED} STEPS=${STEPS} CHURN=${CHURN ? 1 : 0} SERVERS=${SERVERS} subscribers=${subscribers.length}`,
)
console.log(
  `total: missed=${total.missed} changes=${total.changes} invalidations=${total.invalidations} extra=${total.extra} (extra per write ${(total.extra / STEPS).toFixed(3)})`,
)
console.log('per shape (extra per write):')
for (const [shape, c] of byShape)
  console.log(
    `  ${shape.padEnd(16)} missed=${c.missed} changes=${c.changes} invalidations=${c.invalidations} extra=${c.extra} (${(c.extra / STEPS).toFixed(3)}/write)`,
  )
console.log('per write (the extra refetches it caused):')
for (const [write, c] of [...byWrite].sort(([, a], [, b]) => b.extra - a.extra))
  console.log(`  ${write.padEnd(18)} missed=${c.missed} changes=${c.changes} extra=${c.extra}`)
console.log(
  `bursts: missed=${burstMisses} (${BURSTS} bursts of ${BURST_WRITES} writes, refetch window ${BURST_WINDOW} ms, ${burstRefetches} refetches)`,
)
console.log(`writes failed other than by the database: ${failedWrites.length}`)
const runs = [...writeRuns].sort(([a], [b]) => a.localeCompare(b))
console.log(
  `writes refused of run: ${runs.map(([write, r]) => `${write} ${r.refused}/${r.runs}${r.skipped ? ` (${r.skipped} skipped)` : ''}`).join(', ')}`,
)
// A rollback that ran is one whose writes ran before it undid them: neither refused nor skipped.
const unwitnessed = [...ISOLATED_ROLLBACKS.values()].filter((write) => !isolatedRollbacks.get(write))
console.log(`rollbacks never run alone: ${unwitnessed.length}${unwitnessed.map((write) => ` ${write}`).join('')}`)
const scripted = [...SCRIPTED_WRITES.values()]
console.log(
  `reads a rolled-back write changed: ${rolledBackChanges.length}${rolledBackChanges
    .slice(0, 3)
    .map((c) => `\n  ${c}`)
    .join('')}`,
)
console.log(
  `reads a rolled-back write invalidated: ${rolledBackInvalidations.length}${rolledBackInvalidations
    .slice(0, 3)
    .map((c) => `\n  ${c}`)
    .join('')}`,
)
// The scripted writes make their case once: one refused, or the last changing no read joining them, they made none.
const joinWatched = subscribers.some((sub) => JOIN_WITNESSES.includes(sub.shape))
const noCase = scripted.filter(
  (write, i) => writeRuns.get(write)?.refused || (i === scripted.length - 1 && joinWatched && !joinWitnessed),
)
console.log(`scripted writes that made no case: ${noCase.length}${noCase.map((write) => ` ${write}`).join('')}`)
console.log(`volatile reads shared: ${sharedVolatile.length} of ${volatile.length}`)
console.log(`reads holding another read's rows: ${misshared.length}${misshared.map((s) => ` ${s.shape}`).join('')}`)
console.log(`derived: rows held=${heldRows} of ${subscribers.filter((s) => s.derive).length} derived subscribers`)
const receiverLost = transactions !== undefined && transactions.wrapped !== transactions.native
if (transactions)
  console.log(
    `transactions called on an object: ${receiverLost ? `native ${transactions.native}, wrapped ${transactions.wrapped}` : 'as native'}`,
  )
for (const miss of misses.slice(0, 10)) console.log(`MISSED ${miss}`)
for (const failure of failedWrites.slice(0, 10)) console.log(`FAILED ${failure}`)
const failed =
  total.missed > 0 ||
  burstMisses > 0 ||
  heldRows > 0 ||
  failedWrites.length > 0 ||
  rolledBackChanges.length > 0 ||
  rolledBackInvalidations.length > 0 ||
  noCase.length > 0 ||
  unwitnessed.length > 0 ||
  sharedVolatile.length > 0 ||
  misshared.length > 0 ||
  receiverLost
process.exit(failed ? 1 : 0)

// ── Helpers ──

async function writeArgs(): Promise<WriteArgs> {
  const ids = async (table: string) => (await query(`select id from ${table} order by id`)).map((r) => Number(r.id))
  // One admin connection: one query at a time.
  const todos = await ids('todos')
  const tags = await ids('tags')
  const users = await ids('users')
  const value = Math.floor(random() * 1000)
  return {
    todo: todos.length && random() < 0.95 ? pick(todos) : 9999,
    tag: tags.length ? pick(tags) : 9999,
    user: users.length ? pick(users) : 1,
    otherUser: users.length ? pick(users) : 1,
    value,
    // Mixed case: Postgres sorts it by the database's collation, unlike JavaScript.
    text: `${'abcAB'[value % 5]}${value}`,
    date: new Date(Date.UTC(2026, 10, 10, 8, 0, value)),
  }
}

/** The result as text; for a top-k with ties, which tied rows come back isn't defined, so only their values count. */
function canonical(shape: string, result: unknown): string {
  const text = (value: unknown) => JSON.stringify(value, (_key, v) => (typeof v === 'bigint' ? String(v) : v))
  // Every read gives rows: anything else, the same each time, would hide every change.
  if (!Array.isArray(result)) throw new Error(`${shape} gave ${text(result)}, not rows`)
  if (shape !== 'priorityTies') return text(result)
  const rows = result as { id: number; priority: number }[]
  const last = rows.at(-1)?.priority
  return text({
    priorities: rows.map((r) => r.priority),
    above: rows.filter((r) => r.priority !== last).map((r) => r.id),
  })
}

/** A better-sqlite3 or bun:sqlite database, as far as a transaction function needs one. */
type SyncSqlite = {
  exec(text: string): unknown
  prepare(text: string): { get(...params: unknown[]): unknown; all(): unknown[] }
  transaction(fn: (this: { tenant: number }) => unknown): {
    (this: unknown): unknown
    immediate(this: unknown): unknown
  }
}

/** What a transaction function inserting the row its object names (`this.tenant`) returns and commits, on `native`
 *  and on `wrapped`: called as a method in the default mode, and through `.immediate` with `call()`. */
function transactionsOnAnObject(native: SyncSqlite, wrapped: SyncSqlite): { native: string; wrapped: string } {
  const run = (db: SyncSqlite) => {
    db.exec('create table tenant_rows (id int)')
    const insert = db.transaction(function () {
      return db.prepare('insert into tenant_rows (id) values (?) returning id').get(this.tenant)
    })
    const attempt = (call: () => unknown) => {
      try {
        return call()
      } catch (err) {
        return String(err)
      }
    }
    const service = { tenant: 1, insert }
    const results = [attempt(() => service.insert()), attempt(() => insert.immediate.call({ tenant: 2 }))]
    return JSON.stringify({ results, committed: db.prepare('select id from tenant_rows order by id').all() })
  }
  return { native: run(native), wrapped: run(wrapped) }
}

function mulberry32(seed: number): () => number {
  return () => {
    seed |= 0
    seed = (seed + 0x6d2b79f5) | 0
    let t = Math.imul(seed ^ (seed >>> 15), 1 | seed)
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296
  }
}
