// pg pools and cursors on PGlite: identical live reads of pools parsing values their own ways share no result, and a
// write through a cursor is announced however much of it was read.

import { AsyncLocalStorage } from 'node:async_hooks'
import { PGLiteSocketServer } from '@electric-sql/pglite-socket'
import pg from 'pg'
import Cursor from 'pg-cursor'
import { REQUEST_CONTEXT } from 'telefunc'
import { expect, it } from 'vitest'
import { liveDatabaseOf } from './database.js'
import { readLive } from '../engine/liveQuery.js'
import { emptyPGlite } from '../test/pglite.js'

const store = ((globalThis as any)._telefunc['getContext/async.ts'].asyncStore ??= new AsyncLocalStorage())

/** The `amount` that the live read of each of `pools`, made for one database, gets when they run at once. */
async function amountsOf(pools: (connectionString: string) => pg.Pool[]): Promise<unknown[]> {
  const pglite = await emptyPGlite()
  await pglite.exec('create table t (id int primary key, amount numeric); insert into t values (1, 12.5)')
  const server = new PGLiteSocketServer({ db: pglite, port: 0, maxConnections: 2 })
  await server.start()
  const made = pools(`postgres://postgres@${server.getServerConn()}/postgres`)
  for (const pool of made) liveDatabaseOf(pool, {})
  const watched = (pool: pg.Pool) =>
    store.run({ [REQUEST_CONTEXT]: { onClose() {} } }, () =>
      readLive(() => pool.query('select amount from t where id = $1', [1]), 'the spec'),
    )
  const cells = await Promise.all(made.map(watched))
  await Promise.all(made.map((pool) => pool.end()))
  await server.stop()
  await pglite.close()
  return cells.map((cell) => (cell.send() as pg.QueryResult).rows[0].amount)
}

it('gives identical live reads of two pg pools each the values its own types parse', async () => {
  class Amount {
    constructor(readonly text: string) {}
  }
  const types = {
    getTypeParser: (oid: number, format?: string) =>
      oid === 1700 ? (text: string) => new Amount(text) : pg.types.getTypeParser(oid, format as 'text'),
  }
  const amounts = await amountsOf((connectionString) => [
    new pg.Pool({ connectionString, max: 1, types }),
    new pg.Pool({ connectionString, max: 1 }),
  ])
  expect(amounts).toStrictEqual([new Amount('12.5'), '12.5'])
})

it("gives identical live reads of two pg pools each the values its clients' setTypeParser() parse", async () => {
  const amounts = await amountsOf((connectionString) => {
    const numbers = new pg.Pool({ connectionString, max: 1 })
    numbers.on('connect', (client) => client.setTypeParser(1700, Number))
    return [numbers, new pg.Pool({ connectionString, max: 1 })]
  })
  expect(amounts).toStrictEqual([12.5, '12.5'])
})

it('announces every row of a write through a cursor closed before its last rows', async () => {
  const pglite = await emptyPGlite()
  await pglite.exec('create table t (id int primary key, x int); insert into t values (1, 0), (2, 0)')
  const server = new PGLiteSocketServer({ db: pglite, port: 0, maxConnections: 1 })
  await server.start()
  const pool = new pg.Pool({ connectionString: `postgres://postgres@${server.getServerConn()}/postgres`, max: 1 })
  liveDatabaseOf(pool, {})
  const cells = await Promise.all(
    [1, 2].map((id) =>
      store.run({ [REQUEST_CONTEXT]: { onClose() {} } }, () =>
        readLive(() => pool.query('select x from t where id = $1', [id]), 'the spec'),
      ),
    ),
  )
  const stale = cells.map(() => 0)
  cells.forEach((cell, i) => {
    cell.onStale(() => stale[i]!++)
    cell.send()
  })
  const client = await pool.connect()
  const cursor = client.query(new Cursor('update t set x = 1 returning id'))
  expect(await cursor.read(1)).toHaveLength(1)
  await cursor.close()
  client.release()
  await new Promise((resolve) => setTimeout(resolve, 50))
  expect(stale).toEqual([1, 1])
  await pool.end()
  await server.stop()
  await pglite.close()
})

/** Writes through two cursors of `pool`, one returning rows and one not, a batch at a time: what each read and event
 *  gave. */
async function readThroughCursors(pool: pg.Pool, rowMode: 'array' | undefined): Promise<unknown[]> {
  const client = await pool.connect()
  const given: unknown[] = []
  const names = (result: { fields: { name: string }[] }) => result.fields.map((field) => field.name)
  const writing = client.query(new Cursor('update t set x = x + 1 returning id', [], { rowMode }))
  // Listened to once the cursor was submitted, as an app may.
  writing.on('row', (row: unknown, result: { fields: { name: string }[] }) => given.push(row, names(result)))
  writing.on('end', (result: { fields: { name: string }[] }) => given.push('end', names(result)))
  given.push(await writing.read(1))
  // The last batch, of exactly the size asked for, through a callback.
  given.push(
    await new Promise((resolve, reject) =>
      writing.read(2, (err, rows, result) => (err ? reject(err) : resolve([rows, names(result)]))),
    ),
  )
  given.push(await writing.read(1))
  await writing.close()
  const quiet = client.query(new Cursor('update t set x = x + 1 where id = 1', [], { rowMode }))
  quiet.on('row', (row: unknown) => given.push(row))
  quiet.on('end', (result: { fields: unknown[]; rows: unknown[] }) => given.push('end', result.fields, result.rows))
  given.push(await quiet.read(10))
  await quiet.close()
  client.release()
  return given
}

it.each([
  ['objects', undefined, [{ id: 1 }], [{ id: 2 }, { id: 3 }]],
  ['arrays', 'array', [[1]], [[2], [3]]],
] as const)(
  'reads a write through a cursor a batch at a time, as %s, as unwrapped: no hidden column in its events and reads',
  async (_, rowMode, first, rest) => {
    const pglite = await emptyPGlite()
    const rows = 'insert into t values (1, 0), (2, 0), (3, 0)'
    await pglite.exec(`create table t (id int primary key, x int); ${rows}`)
    const server = new PGLiteSocketServer({ db: pglite, port: 0, maxConnections: 2 })
    await server.start()
    const connectionString = `postgres://postgres@${server.getServerConn()}/postgres`
    const unwrapped = new pg.Pool({ connectionString, max: 1 })
    const expected = await readThroughCursors(unwrapped, rowMode)
    expect(expected.slice(0, 3)).toEqual([first[0], ['id'], first])
    // The same rows, in the same order.
    await pglite.exec(`truncate t; ${rows}`)
    const pool = new pg.Pool({ connectionString, max: 1 })
    liveDatabaseOf(pool, {})
    const cell = await store.run({ [REQUEST_CONTEXT]: { onClose() {} } }, () =>
      readLive(() => pool.query('select x from t where id = $1', [3]), 'the spec'),
    )
    let stale = 0
    cell.onStale(() => stale++)
    cell.send()
    expect(await readThroughCursors(pool, rowMode)).toEqual(expected)
    expect(expected).toContainEqual([rest, ['id']])
    await new Promise((resolve) => setTimeout(resolve, 50))
    expect(stale).toBe(1)
    await Promise.all([pool.end(), unwrapped.end()])
    await server.stop()
    await pglite.close()
  },
)

it('watches the table a read waiting for a connection, and one joining it, read by the search_path of the connection it gets', async () => {
  const pglite = await emptyPGlite()
  await pglite.exec(`create schema tenant;
    create table p (id int primary key, v int);
    create table tenant.p (id int primary key, v int);
    insert into p values (1, 1);
    insert into tenant.p values (1, 5);`)
  const server = new PGLiteSocketServer({ db: pglite, port: 0, maxConnections: 1 })
  await server.start()
  const pool = new pg.Pool({ connectionString: `postgres://postgres@${server.getServerConn()}/postgres`, max: 1 })
  liveDatabaseOf(pool, {})
  await pool.query('select 1')
  const held = await pool.connect()
  const read = () =>
    store.run({ [REQUEST_CONTEXT]: { onClose() {} } }, () =>
      readLive(() => pool.query('select * from p where id = $1', [1]), 'the spec'),
    )
  const reading = [read(), read()]
  while (pool.waitingCount === 0) await new Promise((resolve) => setTimeout(resolve, 1))
  await held.query('set search_path to tenant, public')
  held.release()
  const cells = await Promise.all(reading)
  const stale = cells.map(() => 0)
  cells.forEach((cell, i) => {
    cell.onStale(() => stale[i]!++)
    expect((cell.send() as pg.QueryResult).rows).toEqual([{ id: 1, v: 5 }])
  })
  await pool.query('update tenant.p set v = 7 where id = 1')
  await new Promise((resolve) => setTimeout(resolve, 50))
  expect(stale).toEqual([1, 1])
  await pool.end()
  await server.stop()
  await pglite.close()
})

it.each(['a connect listener', 'onConnect'] as const)(
  'watches the table a read means on a connection whose search_path %s of the pool set before the wrap',
  async (setup) => {
    const pglite = await emptyPGlite()
    await pglite.exec(`create schema tenant;
      create table p (id int primary key, v int);
      create table tenant.p (id int primary key, v int);
      insert into p values (1, 1);
      insert into tenant.p values (1, 5);`)
    const server = new PGLiteSocketServer({ db: pglite, port: 0, maxConnections: 1 })
    await server.start()
    let tenant = false
    const toTenant = async (client: pg.ClientBase) => {
      if (tenant) await client.query('set search_path to tenant, public')
    }
    const connectionString = `postgres://postgres@${server.getServerConn()}/postgres`
    const pool = new pg.Pool({ connectionString, max: 1, ...(setup === 'onConnect' && { onConnect: toTenant }) })
    if (setup === 'a connect listener') pool.on('connect', (client) => void toTenant(client))
    liveDatabaseOf(pool, {})
    // The catalog loads on a connection as sessions start; the next one is the tenant's.
    await pool.query('select 1')
    const first = await pool.connect()
    await new Promise((resolve) => {
      first.once('end', resolve)
      first.release(true)
    })
    tenant = true
    const cell = await store.run({ [REQUEST_CONTEXT]: { onClose() {} } }, () =>
      readLive(() => pool.query('select * from p where id = $1', [1]), 'the spec'),
    )
    let stale = 0
    cell.onStale(() => stale++)
    expect((cell.send() as pg.QueryResult).rows).toEqual([{ id: 1, v: 5 }])
    await pool.query('update tenant.p set v = 7 where id = 1')
    await new Promise((resolve) => setTimeout(resolve, 50))
    expect(stale).toBe(1)
    await pool.end()
    await server.stop()
    await pglite.close()
  },
)

it.each([
  ['loaded again', true],
  ['not loaded yet', false],
] as const)(
  'answers identical pool reads whose leader asked its role while another client changed the schema, %s',
  async (_, reload) => {
    const pglite = await emptyPGlite()
    await pglite.exec('create table p (id int primary key, v int); insert into p values (1, 2)')
    const server = new PGLiteSocketServer({ db: pglite, port: 0, maxConnections: 2 })
    await server.start()
    const pool = new pg.Pool({ connectionString: `postgres://postgres@${server.getServerConn()}/postgres`, max: 2 })
    liveDatabaseOf(pool, {})
    await pool.query('select 1')
    const [asking, other] = [await pool.connect(), await pool.connect()]
    // Its role unknown, the client asks it first; its answer arrives once the schema changed.
    await asking.query('reset all')
    const stream = (asking as unknown as { connection: { stream: NodeJS.ReadableStream } }).connection.stream
    stream.pause()
    asking.release()
    const read = () =>
      store.run({ [REQUEST_CONTEXT]: { onClose() {} } }, () =>
        readLive(() => pool.query('select v from p where id = $1', [1]), 'the spec'),
      )
    const reading = Promise.all([read(), read()])
    await new Promise((resolve) => setTimeout(resolve, 50))
    await other.query('create table q (id int)')
    if (reload) await other.query('select 1')
    stream.resume()
    other.release()
    const cells = await reading
    const stale = cells.map(() => 0)
    cells.forEach((cell, i) => {
      cell.onStale(() => stale[i]!++)
      expect((cell.send() as pg.QueryResult).rows).toEqual([{ v: 2 }])
    })
    await pool.query('update p set v = 3 where id = 1')
    await new Promise((resolve) => setTimeout(resolve, 50))
    expect(stale).toEqual([1, 1])
    await pool.end()
    await server.stop()
    await pglite.close()
  },
)

/** A wrapped pool of one connection on a database with `p` holding three rows, and a live read of row 3. */
async function poolWatchingRow3(): Promise<{ pool: pg.Pool; stale: () => number; end: () => Promise<void> }> {
  const pglite = await emptyPGlite()
  await pglite.exec('create table p (id int primary key, v int); insert into p values (1, 0), (2, 0), (3, 0)')
  const server = new PGLiteSocketServer({ db: pglite, port: 0, maxConnections: 1 })
  await server.start()
  const pool = new pg.Pool({ connectionString: `postgres://postgres@${server.getServerConn()}/postgres`, max: 1 })
  liveDatabaseOf(pool, {})
  const cell = await store.run({ [REQUEST_CONTEXT]: { onClose() {} } }, () =>
    readLive(() => pool.query('select v from p where id = $1', [3]), 'the spec'),
  )
  let stale = 0
  cell.onStale(() => stale++)
  cell.send()
  const end = async () => {
    await pool.end()
    await server.stop()
    await pglite.close()
  }
  return { pool, stale: () => stale, end }
}

it('sends nothing of a cursor closed before it was sent: the next query runs', async () => {
  const { pool, end } = await poolWatchingRow3()
  const client = await pool.connect()
  await client.query('select 1')
  const cursor = client.query(new Cursor('select 1'))
  await cursor.close()
  expect((await client.query('select 2 as x')).rows).toEqual([{ x: 2 }])
  client.release()
  await end()
})

it.each([
  [
    'as its first row arrives',
    async (cursor: Cursor) => {
      const closed = new Promise((resolve) => cursor.once('row', () => cursor.close(resolve)))
      expect(await cursor.read(1)).toEqual([{ id: 1 }])
      await closed
    },
  ],
  [
    'right after a read was asked',
    async (cursor: Cursor) => {
      const reading = cursor.read(1)
      await cursor.close()
      expect(await reading).toEqual([{ id: 1 }])
    },
  ],
  [
    'right after a read was asked, once sent',
    async (cursor: Cursor) => {
      await new Promise((resolve) => setTimeout(resolve, 50))
      const reading = cursor.read(1)
      await cursor.close()
      expect(await reading).toEqual([{ id: 1 }])
    },
  ],
])('announces every row of a write through a cursor closed %s', async (_, readAndClose) => {
  const { pool, stale, end } = await poolWatchingRow3()
  const client = await pool.connect()
  await readAndClose(client.query(new Cursor('update p set v = 77 returning id')))
  client.release()
  expect((await pool.query('select v from p where id = 3')).rows).toEqual([{ v: 77 }])
  await new Promise((resolve) => setTimeout(resolve, 50))
  expect(stale()).toBe(1)
  await end()
})

/** What a cursor's result is as its reads and events give it: its keys, its rows when spread, and whether each read
 *  and event gives the same fields. */
async function cursorResults(pool: pg.Pool, text: string): Promise<unknown[]> {
  const client = await pool.connect()
  const cursor = client.query(new Cursor(text))
  const results: { fields: unknown[] }[] = []
  cursor.on('row', (_: unknown, result: { fields: unknown[] }) => results.push(result))
  cursor.on('end', (result: { fields: unknown[] }) => results.push(result))
  const read = () =>
    new Promise<{ rows: unknown[]; result: { fields: unknown[]; rows: unknown[] } }>((resolve, reject) =>
      cursor.read(2, (err, rows, result) => (err ? reject(err) : resolve({ rows, result: result as never }))),
    )
  const shapes: unknown[] = []
  // Batches of two rows of three, the last one short.
  for (let rows = 2; rows === 2; ) {
    const batch = await read()
    rows = batch.rows.length
    const { result } = batch
    results.push(result)
    shapes.push(Object.keys(result).sort(), { ...result }.rows, result.fields === result.fields)
  }
  await cursor.close()
  client.release()
  return [...shapes, results.every((result) => result.fields === results[0]!.fields), results.length]
}

it.each([
  ['returning rows', 'update p set v = v + 1 returning id'],
  ['returning none', 'update p set v = v + 1'],
  ['reading', 'select id from p order by id'],
])('gives the result of a cursor %s as unwrapped: its own keys, rows and one list of fields', async (_, text) => {
  const pglite = await emptyPGlite()
  await pglite.exec('create table p (id int primary key, v int); insert into p values (1, 0), (2, 0), (3, 0)')
  const server = new PGLiteSocketServer({ db: pglite, port: 0, maxConnections: 2 })
  await server.start()
  const connectionString = `postgres://postgres@${server.getServerConn()}/postgres`
  const unwrapped = new pg.Pool({ connectionString, max: 1 })
  const expected = await cursorResults(unwrapped, text)
  const pool = new pg.Pool({ connectionString, max: 1 })
  liveDatabaseOf(pool, {})
  const cell = await store.run({ [REQUEST_CONTEXT]: { onClose() {} } }, () =>
    readLive(() => pool.query('select v from p where id = $1', [3]), 'the spec'),
  )
  cell.send()
  expect(await cursorResults(pool, text)).toEqual(expected)
  await Promise.all([pool.end(), unwrapped.end()])
  await server.stop()
  await pglite.close()
})

/** The socket `client` reads its results from: paused, they arrive once it resumes. */
function streamOf(client: pg.PoolClient): NodeJS.ReadableStream {
  return (client as unknown as { connection: { stream: NodeJS.ReadableStream } }).connection.stream
}

/** A wrapped pool of two connections on `p`, and a live read of row 3 made when asked. */
async function poolOfTwo(): Promise<{
  pool: pg.Pool
  watchRow3: () => Promise<() => number>
  end: () => Promise<void>
}> {
  const pglite = await emptyPGlite()
  await pglite.exec('create table p (id int primary key, v int); insert into p values (1, 0), (2, 0), (3, 0)')
  const server = new PGLiteSocketServer({ db: pglite, port: 0, maxConnections: 2 })
  await server.start()
  const pool = new pg.Pool({ connectionString: `postgres://postgres@${server.getServerConn()}/postgres`, max: 2 })
  liveDatabaseOf(pool, {})
  const watchRow3 = async () => {
    const cell = await store.run({ [REQUEST_CONTEXT]: { onClose() {} } }, () =>
      readLive(() => pool.query('select v from p where id = $1', [3]), 'the spec'),
    )
    let stale = 0
    cell.onStale(() => stale++)
    cell.send()
    return () => stale
  }
  const end = async () => {
    await pool.end()
    await server.stop()
    await pglite.close()
  }
  return { pool, watchRow3, end }
}

it.each([
  ['not loaded yet', false],
  ['loaded again by a read made since', true],
] as const)(
  'announces a write through a cursor closed before its last rows once another client changed the schema, %s',
  async (_, reload) => {
    const { pool, watchRow3, end } = await poolOfTwo()
    await watchRow3()
    const [writing, other] = [await pool.connect(), await pool.connect()]
    const cursor = writing.query(new Cursor('update p set v = v + 1 returning id'))
    expect(await cursor.read(1)).toHaveLength(1)
    // The write commits as the cursor closes; its client hears so once the schema changed.
    streamOf(writing).pause()
    const closing = cursor.close()
    await other.query('create table q (id int)')
    other.release()
    const madeSince = reload ? await watchRow3() : undefined
    streamOf(writing).resume()
    await closing
    writing.release()
    await new Promise((resolve) => setTimeout(resolve, 50))
    expect(madeSince?.()).toBe(reload ? 1 : undefined)
    const after = await watchRow3()
    await pool.query('update p set v = 9 where id = 3')
    await new Promise((resolve) => setTimeout(resolve, 50))
    expect(after()).toBe(1)
    expect((await pool.query('select v from p where id = 3')).rows).toEqual([{ v: 9 }])
    await end()
  },
)

it.each(['commit', 'rollback'] as const)(
  'records a write through a cursor closed before its last rows in its transaction once another client changed the schema, then a %s',
  async (end) => {
    const { pool, watchRow3, end: endPool } = await poolOfTwo()
    await watchRow3()
    const [writing, other] = [await pool.connect(), await pool.connect()]
    // The schema changes first; the client changing it hears so once the write was planned.
    streamOf(other).pause()
    const changing = other.query('create table q (id int)')
    await new Promise((resolve) => setTimeout(resolve, 50))
    await writing.query('begin')
    const cursor = writing.query(new Cursor('update p set v = v + 1 returning id'))
    expect(await cursor.read(1)).toHaveLength(1)
    streamOf(other).resume()
    await changing
    other.release()
    await cursor.close()
    await writing.query(end)
    writing.release()
    expect((await pool.query('select v from p where id = 3')).rows).toEqual([{ v: end === 'commit' ? 1 : 0 }])
    const after = await watchRow3()
    await pool.query('update p set v = 9 where id = 3')
    await new Promise((resolve) => setTimeout(resolve, 50))
    expect(after()).toBe(1)
    await endPool()
  },
)

it('runs a live read asking its role before the statement the app sends after it on its client', async () => {
  const { pool, end } = await poolWatchingRow3()
  const client = await pool.connect()
  // Its settings its own, the client's role is asked before the read.
  await client.query('reset all')
  const read = "select current_setting('application_name') as setting, v from p where id = 3"
  const reading = store.run({ [REQUEST_CONTEXT]: { onClose() {} } }, () =>
    readLive(() => client.query(read), 'the spec'),
  )
  const setting = client.query("set application_name to 'later'")
  const [cell] = await Promise.all([reading, setting])
  expect((cell.send() as pg.QueryResult).rows).toEqual([{ setting: '', v: 0 }])
  expect((await client.query(read)).rows).toEqual([{ setting: 'later', v: 0 }])
  client.release()
  await end()
})

it("asks what a live read's literal means before a SET the app sends after it on its client changes it", async () => {
  const pglite = await emptyPGlite()
  await pglite.exec(`set time zone 'UTC'; create table tz (id int primary key, at timestamptz, v int);
    insert into tz values (1, '2026-01-01 12:00Z', 1)`)
  const server = new PGLiteSocketServer({ db: pglite, port: 0, maxConnections: 1 })
  await server.start()
  const pool = new pg.Pool({ connectionString: `postgres://postgres@${server.getServerConn()}/postgres`, max: 1 })
  liveDatabaseOf(pool, {})
  const client = await pool.connect()
  const read = "select id, v from tz where at = '2026-01-01 12:00'"
  const reading = store.run({ [REQUEST_CONTEXT]: { onClose() {} } }, () =>
    readLive(() => client.query(read), 'the spec'),
  )
  const setting = client.query("set time zone 'America/New_York'")
  const [cell] = await Promise.all([reading, setting])
  let stale = 0
  cell.onStale(() => stale++)
  expect((cell.send() as pg.QueryResult).rows).toEqual([{ id: 1, v: 1 }])
  await client.query("set time zone 'UTC'")
  await client.query('update tz set v = 2 where id = 1')
  await new Promise((resolve) => setTimeout(resolve, 50))
  expect((await client.query(read)).rows).toEqual([{ id: 1, v: 2 }])
  expect(stale).toBe(1)
  client.release()
  await pool.end()
  await server.stop()
  await pglite.close()
})

/** A write returning no rows through a cursor of `pool`, a read of `count` rows: what it gives, what another connection
 *  then sees, and the client's next query, sent without closing the cursor unless it `closesAtOnce`, right after the
 *  read. */
async function writeThroughCursor(
  pool: pg.Pool,
  text: string,
  count: number,
  closesAtOnce: boolean,
): Promise<unknown[]> {
  const [client, other] = [await pool.connect(), await pool.connect()]
  const cursor = client.query(new Cursor(text))
  await new Promise((resolve) => setTimeout(resolve, 50))
  const reading = new Promise((resolve, reject) =>
    cursor.read(count, (err, rows, result) => {
      if (err) return reject(err)
      const { rowCount, command, fields } = result as pg.QueryResult
      resolve({ rows, rowCount, command, fields, state: (cursor as unknown as { state: string }).state })
    }),
  )
  const closing = closesAtOnce ? cursor.close() : undefined
  const read = await reading
  const seen = (await other.query('select sum(v)::int as sum from p')).rows
  const next = (await client.query('select 3 as x')).rows
  await (closing ?? cursor.close())
  client.release()
  other.release()
  return [read, seen, next]
}

it.each([
  ['more rows than read', 'update p set v = v + 1', 1, false],
  ['more rows than read, closed at once', 'update p set v = v + 1', 1, true],
  ['as many rows as read', 'update p set v = v + 1', 3, false],
  ['fewer rows than read', 'update p set v = v + 1', 10, false],
  ['no row', 'update p set v = v + 1 where id = 0', 1, false],
] as const)(
  'gives a write returning no rows through a cursor, changing %s, as unwrapped: done and committed after its first read',
  async (_, text, count, closesAtOnce) => {
    const pglite = await emptyPGlite()
    const rows = 'insert into p values (1, 0), (2, 0), (3, 0)'
    await pglite.exec(`create table p (id int primary key, v int); ${rows}`)
    const server = new PGLiteSocketServer({ db: pglite, port: 0, maxConnections: 4 })
    await server.start()
    const connectionString = `postgres://postgres@${server.getServerConn()}/postgres`
    const unwrapped = new pg.Pool({ connectionString, max: 2 })
    const expected = await writeThroughCursor(unwrapped, text, count, closesAtOnce)
    const changed = text.includes('id = 0') ? 0 : 3
    expect(expected).toEqual([
      { rows: [], rowCount: changed, command: 'UPDATE', fields: [], state: 'done' },
      [{ sum: changed }],
      [{ x: 3 }],
    ])
    await pglite.exec(`truncate p; ${rows}`)
    const pool = new pg.Pool({ connectionString, max: 2 })
    liveDatabaseOf(pool, {})
    const cell = await store.run({ [REQUEST_CONTEXT]: { onClose() {} } }, () =>
      readLive(() => pool.query('select v from p where id = $1', [3]), 'the spec'),
    )
    let stale = 0
    cell.onStale(() => stale++)
    cell.send()
    expect(await writeThroughCursor(pool, text, count, closesAtOnce)).toEqual(expected)
    await new Promise((resolve) => setTimeout(resolve, 50))
    expect(stale).toBe(changed === 0 ? 0 : 1)
    await Promise.all([pool.end(), unwrapped.end()])
    await server.stop()
    await pglite.close()
  },
)

it.each([0, 20_000])(
  'asks pg for the rows of ours of a write returning none a batch at a time, the app reading %i rows of its cursor',
  async (count) => {
    const pglite = await emptyPGlite()
    await pglite.exec(
      'create table p (id int primary key, v int); insert into p select i, 0 from generate_series(1, 10001) i',
    )
    const server = new PGLiteSocketServer({ db: pglite, port: 0, maxConnections: 2 })
    await server.start()
    const pool = new pg.Pool({ connectionString: `postgres://postgres@${server.getServerConn()}/postgres`, max: 2 })
    liveDatabaseOf(pool, {})
    const cell = await store.run({ [REQUEST_CONTEXT]: { onClose() {} } }, () =>
      readLive(() => pool.query('select v from p where id = $1', [3]), 'the spec'),
    )
    cell.send()
    // The batches the cursors ask Postgres for.
    const batches: number[] = []
    const prototype = Cursor.prototype as unknown as { _getRows(rows: number, callback: unknown): void }
    const getRows = prototype._getRows
    prototype._getRows = function (rows, callback) {
      batches.push(rows)
      return getRows.call(this, rows, callback)
    }
    try {
      const client = await pool.connect()
      // Asked before the write is planned.
      const writing = client.query(new Cursor('update p set v = v + 1'))
      const read = await new Promise((resolve, reject) =>
        writing.read(count, (err, rows, result) => {
          if (err) return reject(err)
          const { rowCount, command } = result as pg.QueryResult
          resolve({ rows, rowCount, command })
        }),
      )
      expect(read).toEqual({ rows: [], rowCount: 10001, command: 'UPDATE' })
      expect(batches.length).toBeGreaterThan(1)
      expect(batches.every((rows) => rows > 0 && rows <= 256)).toBe(true)
      expect((await client.query('select 3 as x')).rows).toEqual([{ x: 3 }])
      await writing.close()
      // The app's own rows come as many at a time as it asks for.
      batches.length = 0
      const reading = client.query(new Cursor('select id from p'))
      expect(await reading.read(count)).toHaveLength(10001)
      await reading.close()
      expect(batches).toEqual([count])
      client.release()
    } finally {
      prototype._getRows = getRows
    }
    await pool.end()
    await server.stop()
    await pglite.close()
  },
)

it('calls back every close of a cursor asked with a read before it was sent', async () => {
  const { pool, end } = await poolWatchingRow3()
  const client = await pool.connect()
  await client.query('select 1')
  const cursor = client.query(new Cursor('select id from p order by id'))
  const reading = cursor.read(1)
  const closes = [cursor.close(), cursor.close()]
  expect(await reading).toEqual([{ id: 1 }])
  await Promise.all(closes)
  expect((await client.query('select 2 as x')).rows).toEqual([{ x: 2 }])
  client.release()
  await end()
})
