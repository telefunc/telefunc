// What the user pays on Postgres: the same Drizzle app over a plain `pg.Pool` and through `liveDrizzle()`, with
// writes sent open-loop at a fixed rate, reads at a fixed rate, and N clients each keeping one live read fresh.
//
//   PG_PORT=<port> MODE=plain|live RATE=1000 READ_RATE=200 SECONDS=10 N=1000 FEED=0|1 WINDOW=<ms> node --expose-gc latency.ts
//
// DB_CPU_STAT=<the database container's cgroup cpu.stat>: also reports the cores Postgres used during the load.
//
// Each client watches its own user's latest todos, or with FEED=1 the latest todos of everyone (a public feed). A
// client refetches when its read is invalidated, as a client `Live` does: through `Refetcher`, with `WINDOW` ms between
// refetch starts under load (default: the package's; 0: one refetch in flight and one more queued). Latency is
// measured from when a statement was due, so a saturated pool shows as queueing. After the load, isolated writes, one
// every 300 ms, measure how long a client takes to learn of a write and to have its new rows.

import assert from 'node:assert'
import { AsyncLocalStorage } from 'node:async_hooks'
import { loadavg } from 'node:os'
import { readFileSync } from 'node:fs'
import { liveDrizzle } from '@telefunc/live/drizzle/postgres'
import { desc, eq, sql } from 'drizzle-orm'
import { drizzle } from 'drizzle-orm/node-postgres'
import { boolean, integer, pgTable, serial, text, timestamp } from 'drizzle-orm/pg-core'
import pg from 'pg'
import type { LiveCell } from '../../packages/live/dist/live/live.js'
import { Router } from '../../packages/live/dist/match/router.js'
import { REFETCH_WINDOW, Refetcher } from '../../packages/live/dist/live/refetcher.js'
import { getGlobalObject } from '../../packages/telefunc/dist/utils/getGlobalObject.js'
import { hasProp } from '../../packages/telefunc/dist/utils/hasProp.js'

const MODE = process.env.MODE ?? 'live'
const RATE = Number(process.env.RATE ?? 1000)
const READ_RATE = Number(process.env.READ_RATE ?? 200)
const SECONDS = Number(process.env.SECONDS ?? 10)
const N = Number(process.env.N ?? 1000)
const FEED = process.env.FEED === '1'
const WINDOW = Number(process.env.WINDOW ?? REFETCH_WINDOW)
const ISOLATED_WRITES = 20
const USERS = Math.max(N, 1000)
const TODOS_PER_USER = 20

const todos = pgTable('todos', {
  id: serial('id').primaryKey(),
  userId: integer('user_id').notNull(),
  text: text('text').notNull(),
  done: boolean('done').notNull(),
  updatedAt: timestamp('updated_at', { withTimezone: true }).notNull(),
})

const url = `postgres://postgres:postgres@127.0.0.1:${process.env.PG_PORT}/${process.env.PG_DATABASE ?? 'postgres'}`
const admin = new pg.Client({ connectionString: url })
await admin.connect()
await admin.query(`
  drop table if exists todos;
  create table todos (id serial primary key, user_id int not null, text text not null, done boolean not null, updated_at timestamptz not null);
  create index on todos (user_id, updated_at desc);
  create index on todos (updated_at desc);
  insert into todos (user_id, text, done, updated_at)
    select u, 'todo ' || t, t % 2 = 0, '2026-11-10'::timestamptz + (t || ' minutes')::interval
    from generate_series(1, ${USERS}) u, generate_series(1, ${TODOS_PER_USER}) t;
  analyze todos;
`)
await admin.end()

const pool = new pg.Pool({ connectionString: url, max: 20 })
const db = MODE === 'live' ? liveDrizzle(drizzle({ client: pool })) : drizzle({ client: pool })
const latest = (user: number) =>
  FEED
    ? db.select().from(todos).orderBy(desc(todos.updatedAt)).limit(20)
    : db.select().from(todos).where(eq(todos.userId, user)).orderBy(desc(todos.updatedAt)).limit(20)

// ── Telefunction calls ──

const store = getGlobalObject<{ asyncStore: AsyncLocalStorage<object> }>('context/context.ts', () => ({
  asyncStore: new AsyncLocalStorage(),
})).asyncStore
const REQUEST_CONTEXT = Symbol.for('telefunc.requestContext')

/** Runs a read as a telefunction call would (ending with `.live()` in live mode); returns how to watch its `Live` as
 *  the response sending it does. */
async function call(user: number) {
  const closing: (() => void)[] = []
  const context: Record<symbol, unknown> = { [REQUEST_CONTEXT]: { onClose: (cb: () => void) => closing.push(cb) } }
  const live = await store.run(context, async () => {
    const query = latest(user)
    if (MODE !== 'live') {
      await query
      return undefined
    }
    assert(hasProp(query, 'live', 'function'))
    return (await query.live()) as LiveCell<unknown>
  })
  return {
    watch(onStale: () => void) {
      live?.send()
      live?.onStale(onStale)
    },
    close: () => closing.forEach((cb) => cb()),
  }
}

// ── Clients keeping a live read fresh ──

let invalidations = 0
let refetches = 0
let refetchesInFlight = 0
class Client {
  readonly user: number
  private readonly refetcher = new Refetcher(() => this.refetch(), WINDOW)
  /** Called on the next invalidation and on the next fetched rows: the isolated writes' clocks. */
  onInvalidated: (() => void) | undefined
  onFetched: (() => void) | undefined
  constructor(user: number) {
    this.user = user
  }
  async fetch(): Promise<void> {
    const { watch } = await call(this.user)
    watch(() => this.invalidated())
    this.onFetched?.()
  }
  stop() {
    this.refetcher.stop()
  }
  private invalidated() {
    invalidations++
    this.onInvalidated?.()
    this.refetcher.stale()
  }
  /** Refetches during the load. */
  refetches = 0
  private async refetch() {
    refetches++
    this.refetches++
    refetchesInFlight++
    try {
      await this.fetch()
    } finally {
      refetchesInFlight--
    }
  }
}

global.gc?.()
const heapBefore = process.memoryUsage().heapUsed
const clients = Array.from({ length: N }, (_, i) => new Client(1 + (i % USERS)))
for (let i = 0; i < clients.length; i += 50) await Promise.all(clients.slice(i, i + 50).map((c) => c.fetch()))
global.gc?.()
const heapPerClientKB = N > 0 ? (process.memoryUsage().heapUsed - heapBefore) / N / 1024 : 0
invalidations = 0
refetches = 0
for (const client of clients) client.refetches = 0

let engineNs = 0n
const route = Router.prototype.route
Router.prototype.route = function (this: Router, ...args: Parameters<Router['route']>) {
  const start = process.hrtime.bigint()
  route.apply(this, args)
  engineNs += process.hrtime.bigint() - start
}

// ── Open-loop load ──

/** Numbers in [0, 1) that `seed` decides. Reads and writes draw from their own: how their timers interleave changes
 *  neither's rows. */
function makeRandom(seed: number): () => number {
  return () => {
    seed = (seed * 16807) % 2147483647
    return seed / 2147483647
  }
}
const writeRandom = makeRandom(1)
const readRandom = makeRandom(2)
let maxId = USERS * TODOS_PER_USER

async function write(i: number) {
  const r = writeRandom()
  const todo = 1 + Math.floor(writeRandom() * maxId)
  const at = new Date(Date.UTC(2026, 10, 11, 0, 0, 0, i))
  if (r < 0.4)
    await db
      .update(todos)
      .set({ text: `edited ${i}`, updatedAt: at })
      .where(eq(todos.id, todo))
  else if (r < 0.8)
    await db
      .update(todos)
      .set({ done: sql`not ${todos.done}` })
      .where(eq(todos.id, todo))
  else if (r < 0.95) {
    maxId++
    await db
      .insert(todos)
      .values({ userId: 1 + Math.floor(writeRandom() * USERS), text: `new ${i}`, done: false, updatedAt: at })
  } else await db.delete(todos).where(eq(todos.id, todo))
}

async function read() {
  const { close } = await call(1 + Math.floor(readRandom() * USERS))
  close()
}

/** Starts `run(i)` at `rate` per second for `SECONDS`, without waiting for earlier ones; returns each one's latency. */
async function openLoop(rate: number, run: (i: number) => Promise<void>): Promise<number[]> {
  const latencies: number[] = []
  const pending: Promise<void>[] = []
  const start = performance.now()
  const total = Math.round(rate * SECONDS)
  for (let i = 0; i < total; i++) {
    const due = start + (i * 1000) / rate
    const wait = due - performance.now()
    if (wait > 1) await new Promise((resolve) => setTimeout(resolve, wait))
    pending.push(timed(i, due))
  }
  await Promise.all(pending)
  return latencies

  async function timed(i: number, due: number): Promise<void> {
    await run(i)
    latencies.push(performance.now() - due)
  }
}

/** Postgres's CPU time (µs), commits and rows read so far. */
async function databaseLoad(): Promise<{ cpu: number; commits: number; rows: number }> {
  const stat = process.env.DB_CPU_STAT ? readFileSync(process.env.DB_CPU_STAT, 'utf8') : ''
  const client = new pg.Client({ connectionString: url })
  await client.connect()
  const { rows } = await client.query(
    `select xact_commit::text as commits, (tup_returned + tup_fetched)::text as rows
     from pg_stat_database where datname = current_database()`,
  )
  await client.end()
  return {
    cpu: Number(/usage_usec (\d+)/.exec(stat)?.[1]),
    commits: Number(rows[0].commits),
    rows: Number(rows[0].rows),
  }
}

const loadBefore = await databaseLoad()
const cpuBefore = process.cpuUsage()
const loadStart = performance.now()
const [writeLatencies, readLatencies] = await Promise.all([openLoop(RATE, write), openLoop(READ_RATE, read)])
const loadSeconds = (performance.now() - loadStart) / 1000
const cpu = process.cpuUsage(cpuBefore)
while (refetchesInFlight > 0) await new Promise((resolve) => setTimeout(resolve, 10))
// Postgres publishes other sessions' counts within a second.
await new Promise((resolve) => setTimeout(resolve, 1100))
const loadAfter = await databaseLoad()
const settledSeconds = (performance.now() - loadStart) / 1000
// Counted before the isolated writes, which refetch on their own.
const loadInvalidations = invalidations
const loadRefetches = refetches
const loadEngineNs = engineNs
const maxClientRefetches = Math.max(...clients.map((c) => c.refetches))
const isolated = MODE === 'live' ? await isolatedWrites() : undefined

/** Resolves once `client`, told of a write, fetched the new rows. */
async function fetchedAfter(told: Promise<void>, client: Client): Promise<void> {
  await told
  await new Promise<void>((resolve) => (client.onFetched = resolve))
}

/** Writes one row a client watches, one at a time with nothing else running: how long until the client is told
 *  (`invalidation`), and until it has fetched the new rows (`refetch`). */
async function isolatedWrites(): Promise<{ invalidation: number[]; refetch: number[] }> {
  const invalidation: number[] = []
  const refetch: number[] = []
  for (let i = 0; i < ISOLATED_WRITES; i++) {
    await new Promise((resolve) => setTimeout(resolve, 300))
    const client = clients[i % clients.length]
    assert(client)
    const start = performance.now()
    const told = new Promise<void>((resolve) => (client.onInvalidated = resolve))
    const fetched = fetchedAfter(told, client)
    await db.insert(todos).values({
      userId: client.user,
      text: `isolated ${i}`,
      done: false,
      updatedAt: new Date(Date.UTC(2027, 0, 1, 0, 0, i)),
    })
    await told
    invalidation.push(performance.now() - start)
    await fetched
    refetch.push(performance.now() - start)
    client.onInvalidated = client.onFetched = undefined
  }
  return { invalidation, refetch }
}

const percentile = (values: number[], p: number) => {
  const sorted = [...values].sort((a, b) => a - b)
  const value = sorted[Math.min(sorted.length - 1, Math.floor((sorted.length * p) / 100))]
  assert(value !== undefined)
  return Number(value.toFixed(2))
}
const [load] = loadavg()
assert(load !== undefined)
console.log(
  JSON.stringify({
    mode: MODE,
    feed: FEED,
    N,
    rate: RATE,
    writesPerSecond: Math.round(writeLatencies.length / loadSeconds),
    writeMs: { p50: percentile(writeLatencies, 50), p99: percentile(writeLatencies, 99) },
    readMs: { p50: percentile(readLatencies, 50), p99: percentile(readLatencies, 99) },
    window: MODE === 'live' ? WINDOW : undefined,
    isolatedInvalidationMs: isolated && {
      p50: percentile(isolated.invalidation, 50),
      max: percentile(isolated.invalidation, 100),
    },
    isolatedRefetchMs: isolated && { p50: percentile(isolated.refetch, 50), max: percentile(isolated.refetch, 100) },
    engineUsPerWrite: Number((Number(loadEngineNs / 1000n) / writeLatencies.length).toFixed(1)),
    invalidationsPerSecond: Math.round(loadInvalidations / loadSeconds),
    refetchesPerSecond: Math.round(loadRefetches / loadSeconds),
    maxRefetchesPerClientPerSecond: Number((maxClientRefetches / loadSeconds).toFixed(1)),
    heapPerClientKB: Number(heapPerClientKB.toFixed(1)),
    nodeCores: Number(((cpu.user + cpu.system) / 1e6 / loadSeconds).toFixed(2)),
    dbCores: Number(((loadAfter.cpu - loadBefore.cpu) / 1e6 / settledSeconds).toFixed(2)),
    dbCommitsPerSecond: Math.round((loadAfter.commits - loadBefore.commits) / settledSeconds),
    dbRowsPerSecond: Math.round((loadAfter.rows - loadBefore.rows) / settledSeconds),
    load: load.toFixed(2),
  }),
)
for (const client of clients) client.stop()
await pool.end()
