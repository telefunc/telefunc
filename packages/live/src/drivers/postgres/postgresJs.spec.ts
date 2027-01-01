// Identical live reads of postgres.js clients share a result only when each caller gets the same rows from it as from its
// own read.

import assert from 'node:assert'
import postgres from 'postgres'
import { expect, it } from 'vitest'
import { livePostgresOf } from './livePostgres.js'
import { liveRead, settled } from '../../test/liveRead.js'
import { servedPGlite } from '../../test/pglite.js'

it('gives identical live reads of two postgres.js clients each its own rows, and shares those of one client', async () => {
  const { url, stop } = await servedPGlite(
    "create table t (id int primary key, full_name text); insert into t values (1, 'Alice')",
    { maxConnections: 2 },
  )
  /** The reads of `t` each client sends. */
  const sent: string[] = []
  const clients = () => {
    const options = { max: 1, onnotice: () => {}, debug: (_: unknown, text: string) => void sent.push(text) }
    return [postgres(url, options), postgres(url, { ...options, transform: postgres.camel })] as const
  }
  const read = (sql: postgres.Sql) => sql`select full_name from t where id = ${1}`
  const native = clients()
  const expected = [[...(await read(native[0]))], [...(await read(native[1]))]]
  await Promise.all(native.map((sql) => sql.end()))
  expect(expected).toEqual([[{ full_name: 'Alice' }], [{ fullName: 'Alice' }]])

  const [plain, camel] = clients()
  for (const sql of [plain, camel]) livePostgresOf(sql, {})
  const watched = (sql: postgres.Sql) => liveRead(() => read(sql))
  const rowsOf = async (sqls: postgres.Sql[]) => {
    sent.length = 0
    const reads = await Promise.all(sqls.map(watched))
    return reads.map((read) => [...read.sent])
  }
  expect(await rowsOf([plain, camel])).toEqual(expected)
  expect(sent.filter((text) => text.includes('from t'))).toHaveLength(2)
  // Until the first read learned what its value means, identical reads come one after the other.
  await camel`select 1`
  expect(await rowsOf([camel, camel])).toEqual([expected[1], expected[1]])
  expect(sent.filter((text) => text.includes('from t'))).toHaveLength(1)
  await Promise.all([plain.end(), camel.end()])
  await stop()
})

it("gives identical live reads of one postgres.js client the values of its custom type's class", async () => {
  class Amount {
    constructor(readonly text: string) {}
  }
  const { url, stop } = await servedPGlite(
    'create table t (id int primary key, amount numeric); insert into t values (1, 12.5)',
  )
  const amount = { to: 1700, from: [1700], serialize: String, parse: (text: string) => new Amount(text) }
  const sql = postgres(url, {
    max: 1,
    onnotice: () => {},
    types: { amount },
  })
  livePostgresOf(sql, {})
  const watched = () => liveRead(() => sql<{ amount: Amount }[]>`select amount from t where id = ${1}`)
  const amounts = (await Promise.all([watched(), watched()])).flatMap(({ sent }) => sent.map((row) => row.amount))
  expect(amounts).toStrictEqual([new Amount('12.5'), new Amount('12.5')])
  expect(amounts[0]).not.toBe(amounts[1])
  await sql.end()
  await stop()
})

it('gives identical live reads of one postgres.js client the bytes of its custom type, with what its class adds', async () => {
  /** Bytes with what the parser learned about them, set on each instance. */
  class Document extends Uint8Array {
    declare mimeType: string
  }
  const { url, stop } = await servedPGlite(
    'create table t (id int primary key, body numeric); insert into t values (1, 12.5)',
  )
  const document = {
    to: 1700,
    from: [1700],
    serialize: String,
    parse: (text: string) => Object.assign(new Document(new TextEncoder().encode(text)), { mimeType: 'text/plain' }),
  }
  const sql = postgres(url, {
    max: 1,
    onnotice: () => {},
    types: { document },
  })
  livePostgresOf(sql, {})
  const watched = () => liveRead(() => sql<{ body: Document }[]>`select body from t where id = ${1}`)
  const bodies = (await Promise.all([watched(), watched()])).flatMap(({ sent }) => sent.map((row) => row.body))
  expect(bodies.map((body) => [body.constructor, body.mimeType, [...body]])).toEqual([
    [Document, 'text/plain', [49, 50, 46, 53]],
    [Document, 'text/plain', [49, 50, 46, 53]],
  ])
  await sql.end()
  await stop()
})

it('gives identical live reads of one postgres.js client by bytes each its own buffer', async () => {
  const { url, stop } = await servedPGlite(
    "create table t (id bytea primary key, bytes bytea); insert into t values ('\\x01', '\\x0a0b')",
  )
  const sent: string[] = []
  const sql = postgres(url, {
    max: 1,
    onnotice: () => {},
    debug: (_: unknown, text: string) => void sent.push(text),
  })
  livePostgresOf(sql, {})
  const watched = (id: Uint8Array) => liveRead(() => sql<{ bytes: Buffer }[]>`select bytes from t where id = ${id}`)
  // A read asking what its value means holds the connection until answered: identical reads then come after it.
  await watched(Buffer.from([1]))
  await sql`select 1`
  sent.length = 0
  const buffers = (await Promise.all([watched(Buffer.from([1])), watched(new Uint8Array([1]))])).flatMap(({ sent }) =>
    sent.map((row) => row.bytes),
  )
  expect(sent.filter((text) => text.includes('from t'))).toHaveLength(1)
  expect(buffers.map((buffer) => Buffer.isBuffer(buffer))).toEqual([true, true])
  const [first, second] = buffers
  assert(first)
  assert(second)
  first[0] = 0
  expect([...second]).toEqual([10, 11])
  await sql.end()
  await stop()
})

it.each([
  ['a write', (sql: postgres.Sql) => sql.unsafe('select audit()')],
  ['a text of statements', (sql: postgres.Sql) => sql.unsafe('select audit(); select 1').simple()],
])('fails %s the pool has no connection to run in a transaction of ours for', async (_, write) => {
  const { url, stop } = await servedPGlite(`create table audit (what text);
    create function audit() returns void language plpgsql as $$
      begin execute 'insert into audit values (''signup'')'; end $$;`)
  const closed = Promise.withResolvers<void>()
  const sql = postgres(url, { max: 1, onnotice: () => {}, onclose: () => closed.resolve() })
  livePostgresOf(sql, {})
  await sql`select 1`
  await stop()
  // The pool sees its connection close: a reserve then connects anew, and fails.
  await closed.promise
  let timer: ReturnType<typeof setTimeout> | undefined
  const settled = await Promise.race([
    write(sql).then(
      () => 'resolved',
      () => 'rejected',
    ),
    new Promise((resolve) => {
      timer = setTimeout(() => resolve('pending'), 2000)
    }),
  ])
  clearTimeout(timer)
  expect(settled).toBe('rejected')
  await sql.end({ timeout: 0 })
})

it.each([
  ['search_path', 'set search_path to tenant'],
  ['role', 'set role tenant'],
])('watches the table a name means on a connection reserved after another one set its %s', async (_, set) => {
  // Sessions start with `"$user", public`: `p` is `public.p` for the login, `tenant.p` for the role `tenant`.
  const { url, stop } = await servedPGlite(`create role tenant;
    create schema tenant;
    create table p (id int primary key, v int);
    create table tenant.p (id int primary key, v int);
    insert into p values (1, 2);
    insert into tenant.p values (1, 1);
    grant usage on schema tenant to tenant;
    grant select, update on p, tenant.p to tenant;
    set search_path to "$user", public;`)
  const sql = postgres(url, { max: 1, onnotice: () => {} })
  livePostgresOf(sql, {})
  const first = await sql.reserve()
  await first.unsafe(set)
  first.release()
  // The pool's one connection, with what the first reservation set.
  const second = await sql.reserve()
  const { sent, stale } = await liveRead(() => second`select v from p where id = ${1}`)
  expect([...sent]).toEqual([{ v: 1 }])
  await second`update tenant.p set v = 5 where id = 1`
  second.release()
  await settled()
  expect(stale()).toBe(1)
  await sql.end()
  await stop()
})

it.each([
  ['a transaction', (sql: postgres.Sql) => sql.begin((tx) => tx`set search_path to tenant`)],
  [
    'a reserved connection',
    async (sql: postgres.Sql) => {
      const reserved = await sql.reserve()
      await reserved`set search_path to tenant`
      reserved.release()
    },
  ],
])('tells the table a one-connection pool writes once %s replaced the search_path it had set', async (_, replace) => {
  const { url, stop } = await servedPGlite(`create schema tenant;
    create table p (id int primary key, v int);
    create table tenant.p (id int primary key, v int);
    insert into p values (1, 2);
    insert into tenant.p values (1, 1);`)
  const sql = postgres(url, { max: 1, onnotice: () => {} })
  livePostgresOf(sql, {})
  await sql`set search_path to public`
  await replace(sql)
  const ofPublic = await liveRead(() => sql`select v from public.p where id = 1`)
  const ofTenant = await liveRead(() => sql`select v from tenant.p where id = 1`)
  await sql`update p set v = 5 where id = 1`
  await settled()
  expect([ofPublic.stale(), ofTenant.stale()]).toEqual([0, 1])
  await sql.end()
  await stop()
})

it('asks the role of a transaction of a pool one of whose connections set its search_path, and watches its read', async () => {
  const { url, stop } = await servedPGlite('create table p (id int primary key, v int); insert into p values (1, 2)', {
    maxConnections: 2,
  })
  const sql = postgres(url, { max: 2, onnotice: () => {} })
  livePostgresOf(sql, {})
  await sql`set search_path to public`
  const transaction = () => sql.begin((tx) => [tx`select v from public.p`, tx`select 1 as one`])
  const { sent, stale } = await liveRead(transaction)
  expect(sent.map((rows) => [...rows])).toEqual([[{ v: 2 }], [{ one: 1 }]])
  await sql`update p set v = 5 where id = 1`
  await settled()
  expect(stale()).toBe(1)
  await sql.end()
  await stop()
})

it('ends the queries of ours after a live read on a reserved connection before the app may release it', async () => {
  const { url, stop } = await servedPGlite('create table p (id int primary key, v int); insert into p values (1, 2)')
  const sql = postgres(url, { max: 1, onnotice: () => {} })
  livePostgresOf(sql, {})
  const reserved = await sql.reserve()
  const { sent, stale } = await liveRead(() => reserved`select v from p where id = ${1}`)
  expect([...sent]).toEqual([{ v: 2 }])
  reserved.release()
  // The pool's one connection, which ran the read.
  await sql`update p set v = 5 where id = 1`
  await settled()
  expect(stale()).toBe(1)
  await sql.end()
  await stop()
})

it("asks the role of a one-connection pool's diverged connection on it, and gives the connection back", async () => {
  const { url, stop } = await servedPGlite(`create table p (id int primary key, v int); insert into p values (1, 2);
    create function bump() returns void language plpgsql as $$ begin execute 'update p set v = v + 1'; end $$;`)
  const sql = postgres(url, { max: 1, onnotice: () => {} })
  livePostgresOf(sql, {})
  // Its settings its own and its role unknown, a live read asks the role first, on the connection it then runs on.
  await sql`set search_path to public`
  await sql`reset role`
  const { sent, stale } = await liveRead(() => sql`select v from p where id = ${1}`)
  expect([...sent]).toEqual([{ v: 2 }])
  // Its tables unnamed, the write runs in a transaction of ours, on the connection the read gave back.
  await sql`select bump()`
  await settled()
  expect(stale()).toBe(1)
  await sql.end()
  await stop()
})

it("loads the schema another client changed on the connection a one-connection pool's read reserved to ask its role", async () => {
  const { url, stop } = await servedPGlite('create table p (id int primary key, v int); insert into p values (1, 2)', {
    maxConnections: 2,
  })
  const [sql, other] = [postgres(url, { max: 1, onnotice: () => {} }), postgres(url, { max: 1, onnotice: () => {} })]
  for (const client of [sql, other]) livePostgresOf(client, {})
  await other`select 1`
  // The app holds the pool's one connection, whose settings it made its own: a read waits for it to ask its role.
  const held = await sql.reserve()
  await held`set search_path to public`
  await held`reset role`
  const reserve = sql.reserve.bind(sql)
  const reserving = new Promise<void>((resolve) => {
    sql.reserve = () => {
      resolve()
      return reserve()
    }
  })
  const reading = liveRead(() => sql`select v from public.p where id = ${1}`)
  await reserving
  // Its role, once asked, answers for a schema that changed.
  await other`create table q (id int)`
  held.release()
  expect([...(await reading).sent]).toEqual([{ v: 2 }])
  expect([...(await sql`select 42 as x`)]).toEqual([{ x: 42 }])
  await Promise.all([sql.end(), other.end()])
  await stop()
})

it('runs a live read asking its role before the statement the app sends after it on a one-connection pool', async () => {
  const { url, stop } = await servedPGlite('create table p (id int primary key, v int); insert into p values (1, 2)')
  const sql = postgres(url, { max: 1, onnotice: () => {} })
  livePostgresOf(sql, {})
  await sql`reset all`
  const reading = liveRead(() => sql`select current_setting('application_name') as setting, v from p where id = ${1}`)
  const setting = sql`set application_name to 'later'`
  const [{ sent }] = await Promise.all([reading, setting])
  expect([...sent]).toEqual([{ setting: '', v: 2 }])
  await sql.end()
  await stop()
})

it.each(['a reserved connection', 'a one-connection pool'])(
  "asks what a live read's literal means before a SET the app sends after it on %s changes it",
  async (on) => {
    const { url, stop } =
      await servedPGlite(`set time zone 'UTC'; create table tz (id int primary key, at timestamptz, v int);
      insert into tz values (1, '2026-01-01 12:00Z', 1)`)
    const sql = postgres(url, { max: 1, onnotice: () => {} })
    livePostgresOf(sql, {})
    const reserved = on === 'a reserved connection' ? await sql.reserve() : undefined
    const connection = reserved ?? sql
    const read = () => connection`select id, v from tz where at = '2026-01-01 12:00'`
    const reading = liveRead(read)
    const setting = connection`set time zone 'America/New_York'`
    const [{ sent, stale }] = await Promise.all([reading, setting])
    expect([...sent]).toEqual([{ id: 1, v: 1 }])
    await connection`set time zone 'UTC'`
    await connection`update tz set v = 2 where id = 1`
    await settled()
    expect([...(await read())]).toEqual([{ id: 1, v: 2 }])
    expect(stale()).toBe(1)
    reserved?.release()
    await sql.end()
    await stop()
  },
)

// `sql.batch()` is postgres.js 4's own.
it.runIf('batch' in postgres())(
  'tells the rows a batch writes, gives its results, and undoes it whole when a query fails',
  async () => {
    const { url, stop } = await servedPGlite(
      "create table t (id int primary key, x text); insert into t values (1, 'a'), (2, 'a')",
    )
    const sql = postgres(url, { max: 1, onnotice: () => {} })
    livePostgresOf(sql, {})
    const [written, other] = [
      await liveRead(() => sql`select x from t where id = 1`),
      await liveRead(() => sql`select x from t where id = 2`),
    ]
    const update = sql`update t set x = 'b' where id = ${1}`
    const results = await sql.batch([update, sql`select x from t order by id`])
    await settled()
    expect([written.stale(), other.stale()]).toEqual([1, 0])
    expect(results.map((rows) => [...rows])).toEqual([[], [{ x: 'b' }, { x: 'a' }]])
    expect((await update).count).toBe(1)

    const undone = sql`update t set x = 'c' where id = 2`
    const failing = sql.batch([undone, sql`insert into t values (1, 'dup')`])
    await expect(failing).rejects.toMatchObject({ code: '23505', index: 1 })
    await expect(undone).rejects.toMatchObject({ code: '23505', index: 1, skipped: true })
    await settled()
    expect(other.stale()).toBe(0)
    expect([...(await sql`select x from t where id = 2`)]).toEqual([{ x: 'a' }])
    await sql.end()
    await stop()
  },
)

it("tells what a transaction keeps after a value that can't be sent, which postgres.js 4 aborts it for", async () => {
  const { url, stop } = await servedPGlite(
    'create table t (id int primary key, x int); insert into t values (1, 0), (2, 0)',
  )
  const sql = postgres(url, { max: 1, onnotice: () => {} })
  livePostgresOf(sql, {})
  const first = await liveRead(() => sql`select x from t where id = 1`)
  const second = await liveRead(() => sql`select x from t where id = 2`)
  const tx = await sql.reserve()
  await tx`begin`
  await tx`update t set x = 1 where id = 1`
  await expect(tx`update t set x = ${undefined as never}`).rejects.toThrow('Undefined')
  await tx`update t set x = 1 where id = 2`.catch(() => {})
  await settled()
  expect([first.stale(), second.stale()]).toEqual([0, 0])
  await tx`commit`
  tx.release()
  await settled()
  const kept = await sql`select x from t order by id`
  expect([first.stale(), second.stale()]).toEqual(kept.map(({ x }) => x))
  await sql.end()
  await stop()
})

it('refetches only the reads of the rows a write with helpers wrote', async () => {
  const { url, stop } = await servedPGlite('create table t (id int primary key, x int); insert into t values (1, 0)')
  const sql = postgres(url, { max: 1, onnotice: () => {} })
  livePostgresOf(sql, {})
  const reads = await Promise.all(
    [1, 2, 3].map((id) => liveRead(() => sql`select ${sql('x')} from t where id = ${id}`)),
  )
  const inserted = await sql`insert into t ${sql([{ id: 2, x: 0 }])} returning ${sql(['id', 'x'])}`
  expect([...inserted]).toEqual([{ id: 2, x: 0 }])
  await settled()
  expect(reads.map((read) => read.stale())).toEqual([0, 1, 0])
  await sql`update t set ${sql({ x: 1 })} where ${sql`id = ${1}`}`
  await settled()
  expect(reads.map((read) => read.stale())).toEqual([1, 1, 0])
  await sql.end()
  await stop()
})

it("gives a client's `transform.row` the app's rows, as written, and tells its writes", async () => {
  const { url, stop } = await servedPGlite('create table t (id int primary key, x int); insert into t values (1, 0)')
  const from = (row: Record<string, number>) => Object.freeze([String(row.id), row.x])
  const sql = postgres(url, { max: 1, onnotice: () => {}, fetch_types: false, transform: { row: { from } } })
  livePostgresOf(sql, {})
  const { sent, stale } = await liveRead(() => sql`select id, x from t where id = 1`)
  expect([...sent]).toEqual([['1', 0]])
  expect([...(await sql`update t set x = ${1} where id = 1 returning id, x`)]).toEqual([['1', 1]])
  await settled()
  expect(stale()).toBe(1)
  await sql.end()
  await stop()
})
