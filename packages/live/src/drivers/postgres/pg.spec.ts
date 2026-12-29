// pg pools and cursors on PGlite: identical live reads of pools parsing values their own ways share no result, and a
// write through a cursor is announced however much of it was read.

import pg from 'pg'
import Cursor from 'pg-cursor'
import { expect, it } from 'vitest'
import { liveRead, settled } from '../../test/liveRead.js'
import { servedPGlite } from '../../test/pglite.js'
import { livePostgresOf } from './livePostgres.js'

/** The `amount` that the live read of each of `pools`, made for one database, gets when they run at once. */
async function amountsOf(pools: (url: string) => pg.Pool[]): Promise<unknown[]> {
  const { url, stop } = await servedPGlite(
    'create table t (id int primary key, amount numeric); insert into t values (1, 12.5)',
    { maxConnections: 2 },
  )
  const made = pools(url)
  for (const pool of made) livePostgresOf(pool, {})
  const watched = (pool: pg.Pool) => liveRead(() => pool.query('select amount from t where id = $1', [1]))
  const reads = await Promise.all(made.map(watched))
  await Promise.all(made.map((pool) => pool.end()))
  await stop()
  return reads.map(({ sent }) => sent.rows[0].amount)
}

it('gives identical live reads of two pg pools each the values its own types parse', async () => {
  class Amount {
    constructor(readonly text: string) {}
  }
  const types = {
    getTypeParser: (oid: number, format?: string) =>
      oid === 1700 ? (text: string) => new Amount(text) : pg.types.getTypeParser(oid, format as 'text'),
  }
  const amounts = await amountsOf((url) => [
    new pg.Pool({ connectionString: url, max: 1, types }),
    new pg.Pool({ connectionString: url, max: 1 }),
  ])
  expect(amounts).toStrictEqual([new Amount('12.5'), '12.5'])
})

it("gives identical live reads of two pg pools each the values its clients' setTypeParser() parse", async () => {
  const amounts = await amountsOf((url) => {
    const numbers = new pg.Pool({ connectionString: url, max: 1 })
    numbers.on('connect', (client) => client.setTypeParser(1700, Number))
    return [numbers, new pg.Pool({ connectionString: url, max: 1 })]
  })
  expect(amounts).toStrictEqual([12.5, '12.5'])
})

it('announces nothing when a connection is checked with an empty query', async () => {
  const { url, stop } = await servedPGlite('create table t (id int primary key); insert into t values (1)')
  const pool = new pg.Pool({ connectionString: url, max: 1 })
  livePostgresOf(pool, {})
  const { stale } = await liveRead(() => pool.query('select id from t'))
  await pool.query('')
  await settled()
  expect(stale()).toBe(0)
  await pool.end()
  await stop()
})

it('runs a query whose text and rowMode are getters of its class, on a pool and in a transaction', async () => {
  // As a statement of `sql-template-strings`.
  class Statement {
    constructor(
      readonly strings: string[],
      readonly values: unknown[],
    ) {}
    get text() {
      return this.strings.reduce((text, part, i) => `${text}$${i}${part}`)
    }
    get rowMode() {
      return 'array' as const
    }
  }
  const { url, stop } = await servedPGlite('create table t (id int primary key, x int); insert into t values (1, 0)')
  const pool = new pg.Pool({ connectionString: url, max: 1 })
  livePostgresOf(pool, {})
  const one = new Statement(['select id, x from t where id = ', ''], [1])
  const { sent, stale } = await liveRead(() => pool.query(one))
  expect(sent.rows).toEqual([[1, 0]])
  const client = await pool.connect()
  await client.query('begin')
  await client.query(new Statement(['update t set x = ', ' where id = ', ''], [5, 1]))
  expect((await client.query(one)).rows).toEqual([[1, 5]])
  await client.query('commit')
  client.release()
  await settled()
  expect(stale()).toBe(1)
  await pool.end()
  await stop()
})

it('announces every row of a write through a cursor closed before its last rows', async () => {
  const { url, stop } = await servedPGlite(
    'create table t (id int primary key, x int); insert into t values (1, 0), (2, 0)',
  )
  const pool = new pg.Pool({ connectionString: url, max: 1 })
  livePostgresOf(pool, {})
  const reads = await Promise.all([1, 2].map((id) => liveRead(() => pool.query('select x from t where id = $1', [id]))))
  const client = await pool.connect()
  const cursor = client.query(new Cursor('update t set x = 1 returning id'))
  expect(await cursor.read(1)).toHaveLength(1)
  await cursor.close()
  client.release()
  await settled()
  expect(reads.map(({ stale }) => stale())).toEqual([1, 1])
  await pool.end()
  await stop()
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
  given.push(
    await new Promise((resolve, reject) =>
      quiet.read(10, (err, rows, result) => (err ? reject(err) : resolve([rows, result.rows, result.rowCount]))),
    ),
  )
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
    const rows = 'insert into t values (1, 0), (2, 0), (3, 0)'
    const { pglite, url, stop } = await servedPGlite(`create table t (id int primary key, x int); ${rows}`, {
      maxConnections: 2,
    })
    const unwrapped = new pg.Pool({ connectionString: url, max: 1 })
    const expected = await readThroughCursors(unwrapped, rowMode)
    expect(expected.slice(0, 3)).toEqual([first[0], ['id'], first])
    // The same rows, in the same order.
    await pglite.exec(`truncate t; ${rows}`)
    const pool = new pg.Pool({ connectionString: url, max: 1 })
    livePostgresOf(pool, {})
    const { stale } = await liveRead(() => pool.query('select x from t where id = $1', [3]))
    expect(await readThroughCursors(pool, rowMode)).toEqual(expected)
    expect(expected).toContainEqual([rest, ['id']])
    await settled()
    expect(stale()).toBe(1)
    await Promise.all([pool.end(), unwrapped.end()])
    await stop()
  },
)

it('watches the table a read waiting for a connection, and one joining it, read by the search_path of the connection it gets', async () => {
  const { url, stop } = await servedPGlite(`create schema tenant;
    create table p (id int primary key, v int);
    create table tenant.p (id int primary key, v int);
    insert into p values (1, 1);
    insert into tenant.p values (1, 5);`)
  const pool = new pg.Pool({ connectionString: url, max: 1 })
  livePostgresOf(pool, {})
  await pool.query('select 1')
  const held = await pool.connect()
  const read = () => liveRead(() => pool.query('select * from p where id = $1', [1]))
  const reading = [read(), read()]
  while (pool.waitingCount === 0) await new Promise((resolve) => setTimeout(resolve, 1))
  await held.query('set search_path to tenant, public')
  held.release()
  const reads = await Promise.all(reading)
  for (const { sent } of reads) expect(sent.rows).toEqual([{ id: 1, v: 5 }])
  await pool.query('update tenant.p set v = 7 where id = 1')
  await settled()
  expect(reads.map(({ stale }) => stale())).toEqual([1, 1])
  await pool.end()
  await stop()
})

it.each(['a connect listener', 'onConnect'] as const)(
  'watches the table a read means on a connection whose search_path %s of the pool set before the wrap',
  async (setup) => {
    const { url, stop } = await servedPGlite(`create schema tenant;
      create table p (id int primary key, v int);
      create table tenant.p (id int primary key, v int);
      insert into p values (1, 1);
      insert into tenant.p values (1, 5);`)
    let tenant = false
    const toTenant = async (client: pg.ClientBase) => {
      if (tenant) await client.query('set search_path to tenant, public')
    }
    const pool = new pg.Pool({ connectionString: url, max: 1, ...(setup === 'onConnect' && { onConnect: toTenant }) })
    if (setup === 'a connect listener') pool.on('connect', (client) => void toTenant(client))
    livePostgresOf(pool, {})
    // The catalog loads on a connection as sessions start; the next one is the tenant's.
    await pool.query('select 1')
    const first = await pool.connect()
    await new Promise((resolve) => {
      first.once('end', resolve)
      first.release(true)
    })
    tenant = true
    const { sent, stale } = await liveRead(() => pool.query('select * from p where id = $1', [1]))
    expect(sent.rows).toEqual([{ id: 1, v: 5 }])
    await pool.query('update tenant.p set v = 7 where id = 1')
    await settled()
    expect(stale()).toBe(1)
    await pool.end()
    await stop()
  },
)

it.each([
  ['loaded again', true],
  ['not loaded yet', false],
] as const)(
  'answers identical pool reads whose leader asked its role while another client changed the schema, %s',
  async (_, reload) => {
    const { url, stop } = await servedPGlite(
      'create table p (id int primary key, v int); insert into p values (1, 2)',
      { maxConnections: 2 },
    )
    const pool = new pg.Pool({ connectionString: url, max: 2 })
    livePostgresOf(pool, {})
    await pool.query('select 1')
    const [asking, other] = [await pool.connect(), await pool.connect()]
    // Its role unknown, the client asks it first; its answer arrives once the schema changed.
    await asking.query('reset all')
    const { stream } = asking.connection
    stream.pause()
    asking.release()
    const read = () => liveRead(() => pool.query('select v from p where id = $1', [1]))
    const reading = Promise.all([read(), read()])
    await settled()
    await other.query('create table q (id int)')
    if (reload) await other.query('select 1')
    stream.resume()
    other.release()
    const reads = await reading
    for (const { sent } of reads) expect(sent.rows).toEqual([{ v: 2 }])
    await pool.query('update p set v = 3 where id = 1')
    await settled()
    expect(reads.map(({ stale }) => stale())).toEqual([1, 1])
    await pool.end()
    await stop()
  },
)

/** A wrapped pool of one connection on a database with `p` holding three rows, and a live read of row 3. */
async function poolWatchingRow3(): Promise<{ pool: pg.Pool; stale: () => number; end: () => Promise<void> }> {
  const { url, stop } = await servedPGlite(
    'create table p (id int primary key, v int); insert into p values (1, 0), (2, 0), (3, 0)',
  )
  const pool = new pg.Pool({ connectionString: url, max: 1 })
  livePostgresOf(pool, {})
  const { stale } = await liveRead(() => pool.query('select v from p where id = $1', [3]))
  const end = async () => {
    await pool.end()
    await stop()
  }
  return { pool, stale, end }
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
      await settled()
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
  await settled()
  expect(stale()).toBe(1)
  await end()
})

/** The socket `client` reads its results from: paused, they arrive once it resumes. */
function streamOf(client: pg.PoolClient): NodeJS.ReadableStream {
  return client.connection.stream
}

/** A wrapped pool of two connections on `p`, and a live read of row 3 made when asked. */
async function poolOfTwo(): Promise<{
  pool: pg.Pool
  watchRow3: () => Promise<() => number>
  end: () => Promise<void>
}> {
  const { url, stop } = await servedPGlite(
    'create table p (id int primary key, v int); insert into p values (1, 0), (2, 0), (3, 0)',
    { maxConnections: 2 },
  )
  const pool = new pg.Pool({ connectionString: url, max: 2 })
  livePostgresOf(pool, {})
  const watchRow3 = async () => {
    const { stale } = await liveRead(() => pool.query('select v from p where id = $1', [3]))
    return stale
  }
  const end = async () => {
    await pool.end()
    await stop()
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
    await settled()
    expect(madeSince?.()).toBe(reload ? 1 : undefined)
    const after = await watchRow3()
    await pool.query('update p set v = 9 where id = 3')
    await settled()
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
    await settled()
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
    await settled()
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
  const reading = liveRead(() => client.query(read))
  const setting = client.query("set application_name to 'later'")
  const [{ sent }] = await Promise.all([reading, setting])
  expect(sent.rows).toEqual([{ setting: '', v: 0 }])
  expect((await client.query(read)).rows).toEqual([{ setting: 'later', v: 0 }])
  client.release()
  await end()
})

it("asks what a live read's literal means before a SET the app sends after it on its client changes it", async () => {
  const { url, stop } =
    await servedPGlite(`set time zone 'UTC'; create table tz (id int primary key, at timestamptz, v int);
    insert into tz values (1, '2026-01-01 12:00Z', 1)`)
  const pool = new pg.Pool({ connectionString: url, max: 1 })
  livePostgresOf(pool, {})
  const client = await pool.connect()
  const read = "select id, v from tz where at = '2026-01-01 12:00'"
  const reading = liveRead(() => client.query(read))
  const setting = client.query("set time zone 'America/New_York'")
  const [{ sent, stale }] = await Promise.all([reading, setting])
  expect(sent.rows).toEqual([{ id: 1, v: 1 }])
  await client.query("set time zone 'UTC'")
  await client.query('update tz set v = 2 where id = 1')
  await settled()
  expect((await client.query(read)).rows).toEqual([{ id: 1, v: 2 }])
  expect(stale()).toBe(1)
  client.release()
  await pool.end()
  await stop()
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
  await settled()
  const reading = new Promise((resolve, reject) =>
    cursor.read(count, (err, rows, result) => {
      if (err) return reject(err)
      const { rowCount, command, fields } = result
      resolve({ rows, rowCount, command, fields, state: 'state' in cursor && cursor.state })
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
    const rows = 'insert into p values (1, 0), (2, 0), (3, 0)'
    const { pglite, url, stop } = await servedPGlite(`create table p (id int primary key, v int); ${rows}`, {
      maxConnections: 4,
    })
    const unwrapped = new pg.Pool({ connectionString: url, max: 2 })
    const expected = await writeThroughCursor(unwrapped, text, count, closesAtOnce)
    const changed = text.includes('id = 0') ? 0 : 3
    expect(expected).toEqual([
      { rows: [], rowCount: changed, command: 'UPDATE', fields: [], state: 'done' },
      [{ sum: changed }],
      [{ x: 3 }],
    ])
    await pglite.exec(`truncate p; ${rows}`)
    const pool = new pg.Pool({ connectionString: url, max: 2 })
    livePostgresOf(pool, {})
    const { stale } = await liveRead(() => pool.query('select v from p where id = $1', [3]))
    expect(await writeThroughCursor(pool, text, count, closesAtOnce)).toEqual(expected)
    await settled()
    expect(stale()).toBe(changed === 0 ? 0 : 1)
    await Promise.all([pool.end(), unwrapped.end()])
    await stop()
  },
)

it('gives no row, and the count of all it changed, of a write of 10,001 rows returning none through a cursor', async () => {
  const { url, stop } = await servedPGlite(
    'create table p (id int primary key, v int); insert into p select i, 0 from generate_series(1, 10001) i',
    { maxConnections: 2 },
  )
  const pool = new pg.Pool({ connectionString: url, max: 2 })
  livePostgresOf(pool, {})
  await liveRead(() => pool.query('select v from p where id = $1', [3]))
  const client = await pool.connect()
  const writing = client.query(new Cursor('update p set v = v + 1'))
  const read = await new Promise((resolve, reject) =>
    writing.read(20_000, (err, rows, result) => (err ? reject(err) : resolve([rows, result.rowCount, result.command]))),
  )
  expect(read).toEqual([[], 10001, 'UPDATE'])
  expect((await client.query('select 3 as x')).rows).toEqual([{ x: 3 }])
  await writing.close()
  client.release()
  await pool.end()
  await stop()
})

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

it('runs a named prepared delete again once a list it cascades to is watched, and once a column was added', async () => {
  const { url, stop } = await servedPGlite(`create table p (id int primary key);
    create table c (id int primary key, pid int references p on delete cascade);
    insert into p values (1), (2), (3); insert into c values (1, 1), (2, 2), (3, 3)`)
  const pool = new pg.Pool({ connectionString: url, max: 1 })
  livePostgresOf(pool, {})
  const remove = (id: number) => pool.query({ name: 'remove', text: 'delete from p where id = $1', values: [id] })
  await remove(1)
  const { stale } = await liveRead(() => pool.query('select id from c'))
  await remove(2)
  await settled()
  expect(stale()).toBe(1)
  await pool.query('alter table p add column x int')
  await remove(3)
  expect((await pool.query('select id from c')).rows).toEqual([])
  await pool.end()
  await stop()
})

it('gives a named write the binary results its pool asks for', async () => {
  const { url, stop } = await servedPGlite('create table t (id serial primary key, total numeric default 42.25)')
  // `@types/pg` lacks `binary`.
  const config = { connectionString: url, max: 1, binary: true }
  const pool = new pg.Pool(config)
  livePostgresOf(pool, {})
  const { rows } = await pool.query({ name: 'add', text: 'insert into t default values returning total' })
  expect(rows).toEqual([{ total: 42.25 }])
  await pool.end()
  await stop()
})

it('captures the clients a pg pool opened before it was wrapped', async () => {
  const { url, stop } = await servedPGlite(
    "create table t (id int primary key, x text); insert into t values (1, 'a'), (2, 'a')",
  )
  const pool = new pg.Pool({ connectionString: url, max: 1 })
  await pool.query('select 1')
  livePostgresOf(pool, {})
  const xOf = (id: number) => liveRead(() => pool.query('select x from t where id = $1', [id]))
  const [first, second] = [await xOf(1), await xOf(2)]
  await pool.query("update t set x = 'b' where id = 1")
  await settled()
  expect([first.stale(), second.stale()]).toEqual([1, 0])
  await pool.end()
  await stop()
})
