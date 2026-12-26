// Identical live reads of postgres.js clients share a result only when each caller gets the same rows from it as from its
// own read.

import assert from 'node:assert'
import { PGLiteSocketServer } from '@electric-sql/pglite-socket'
import postgres from 'postgres'
import { REQUEST_CONTEXT } from 'telefunc'
import { expect, it } from 'vitest'
import { livePostgresOf } from './postgres.js'
import { readLive } from '../engine/liveQuery.js'
import { emptyPGlite } from '../test/pglite.js'
import { requestStore } from '../test/requestStore.js'

it('gives identical live reads of two postgres.js clients each its own rows, and shares those of one client', async () => {
  const pglite = await emptyPGlite()
  await pglite.exec("create table t (id int primary key, full_name text); insert into t values (1, 'Alice')")
  const server = new PGLiteSocketServer({ db: pglite, port: 0, maxConnections: 2 })
  await server.start()
  const url = `postgres://postgres@${server.getServerConn()}/postgres`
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
  const watched = (sql: postgres.Sql) =>
    requestStore.run({ [REQUEST_CONTEXT]: { onClose() {} } }, () => readLive(() => read(sql), 'the spec'))
  const rowsOf = async (sqls: postgres.Sql[]) => {
    sent.length = 0
    const cells = await Promise.all(sqls.map(watched))
    return cells.map((cell) => [...(cell.send() as unknown[])])
  }
  expect(await rowsOf([plain, camel])).toEqual(expected)
  expect(sent.filter((text) => text.includes('from t'))).toHaveLength(2)
  expect(await rowsOf([camel, camel])).toEqual([expected[1], expected[1]])
  expect(sent.filter((text) => text.includes('from t'))).toHaveLength(1)
  await Promise.all([plain.end(), camel.end()])
  await server.stop()
  await pglite.close()
})

it("gives identical live reads of one postgres.js client the values of its custom type's class", async () => {
  class Amount {
    constructor(readonly text: string) {}
  }
  const pglite = await emptyPGlite()
  await pglite.exec('create table t (id int primary key, amount numeric); insert into t values (1, 12.5)')
  const server = new PGLiteSocketServer({ db: pglite, port: 0, maxConnections: 1 })
  await server.start()
  const amount = { to: 1700, from: [1700], serialize: String, parse: (text: string) => new Amount(text) }
  const sql = postgres(`postgres://postgres@${server.getServerConn()}/postgres`, {
    max: 1,
    onnotice: () => {},
    types: { amount },
  })
  livePostgresOf(sql, {})
  const watched = () =>
    requestStore.run({ [REQUEST_CONTEXT]: { onClose() {} } }, () =>
      readLive(() => sql`select amount from t where id = ${1}`, 'the spec'),
    )
  const amounts = (await Promise.all([watched(), watched()])).flatMap((cell) =>
    (cell.send() as { amount: unknown }[]).map((row) => row.amount),
  )
  expect(amounts).toStrictEqual([new Amount('12.5'), new Amount('12.5')])
  expect(amounts[0]).not.toBe(amounts[1])
  await sql.end()
  await server.stop()
  await pglite.close()
})

it('gives identical live reads of one postgres.js client the bytes of its custom type, with what its class adds', async () => {
  /** Bytes with what the parser learned about them, set on each instance. */
  class Document extends Uint8Array {
    declare mimeType: string
  }
  const pglite = await emptyPGlite()
  await pglite.exec('create table t (id int primary key, body numeric); insert into t values (1, 12.5)')
  const server = new PGLiteSocketServer({ db: pglite, port: 0, maxConnections: 1 })
  await server.start()
  const document = {
    to: 1700,
    from: [1700],
    serialize: String,
    parse: (text: string) => Object.assign(new Document(new TextEncoder().encode(text)), { mimeType: 'text/plain' }),
  }
  const sql = postgres(`postgres://postgres@${server.getServerConn()}/postgres`, {
    max: 1,
    onnotice: () => {},
    types: { document },
  })
  livePostgresOf(sql, {})
  const watched = () =>
    requestStore.run({ [REQUEST_CONTEXT]: { onClose() {} } }, () =>
      readLive(() => sql`select body from t where id = ${1}`, 'the spec'),
    )
  const bodies = (await Promise.all([watched(), watched()])).flatMap((cell) =>
    (cell.send() as { body: Document }[]).map((row) => row.body),
  )
  expect(bodies.map((body) => [body.constructor, body.mimeType, [...body]])).toEqual([
    [Document, 'text/plain', [49, 50, 46, 53]],
    [Document, 'text/plain', [49, 50, 46, 53]],
  ])
  await sql.end()
  await server.stop()
  await pglite.close()
})

it('gives identical live reads of one postgres.js client by bytes each its own buffer', async () => {
  const pglite = await emptyPGlite()
  await pglite.exec("create table t (id bytea primary key, bytes bytea); insert into t values ('\\x01', '\\x0a0b')")
  const server = new PGLiteSocketServer({ db: pglite, port: 0, maxConnections: 1 })
  await server.start()
  const sent: string[] = []
  const sql = postgres(`postgres://postgres@${server.getServerConn()}/postgres`, {
    max: 1,
    onnotice: () => {},
    debug: (_: unknown, text: string) => void sent.push(text),
  })
  livePostgresOf(sql, {})
  const watched = (id: Uint8Array) =>
    requestStore.run({ [REQUEST_CONTEXT]: { onClose() {} } }, () =>
      readLive(() => sql`select bytes from t where id = ${id}`, 'the spec'),
    )
  // A read asking what its value means holds the connection until answered: identical reads then come after it.
  await watched(Buffer.from([1]))
  await new Promise((resolve) => setTimeout(resolve, 50))
  sent.length = 0
  const buffers = (await Promise.all([watched(Buffer.from([1])), watched(new Uint8Array([1]))])).flatMap((cell) =>
    (cell.send() as { bytes: Buffer }[]).map((row) => row.bytes),
  )
  expect(sent.filter((text) => text.includes('from t'))).toHaveLength(1)
  expect(buffers.map((buffer) => Buffer.isBuffer(buffer))).toEqual([true, true])
  const [first, second] = buffers
  assert(first)
  assert(second)
  first[0] = 0
  expect([...second]).toEqual([10, 11])
  await sql.end()
  await server.stop()
  await pglite.close()
})

it.each([
  ['a write', (sql: postgres.Sql) => sql.unsafe('select audit()')],
  ['a text of statements', (sql: postgres.Sql) => sql.unsafe('select audit(); select 1').simple()],
])('fails %s the pool has no connection to run in a transaction of ours for', async (_, write) => {
  const pglite = await emptyPGlite()
  await pglite.exec(`create table audit (what text);
    create function audit() returns void language plpgsql as $$
      begin execute 'insert into audit values (''signup'')'; end $$;`)
  const server = new PGLiteSocketServer({ db: pglite, port: 0, maxConnections: 1 })
  await server.start()
  const sql = postgres(`postgres://postgres@${server.getServerConn()}/postgres`, { max: 1, onnotice: () => {} })
  livePostgresOf(sql, {})
  await sql`select 1`
  await server.stop()
  // The pool sees its connection close: a reserve then connects anew, and fails.
  await new Promise((resolve) => setTimeout(resolve, 100))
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
  await pglite.close()
})

it.each([
  ['search_path', 'set search_path to tenant'],
  ['role', 'set role tenant'],
])('watches the table a name means on a connection reserved after another one set its %s', async (_, set) => {
  // Sessions start with `"$user", public`: `p` is `public.p` for the login, `tenant.p` for the role `tenant`.
  const pglite = await emptyPGlite()
  await pglite.exec(`create role tenant;
    create schema tenant;
    create table p (id int primary key, v int);
    create table tenant.p (id int primary key, v int);
    insert into p values (1, 2);
    insert into tenant.p values (1, 1);
    grant usage on schema tenant to tenant;
    grant select, update on p, tenant.p to tenant;
    set search_path to "$user", public;`)
  const server = new PGLiteSocketServer({ db: pglite, port: 0, maxConnections: 1 })
  await server.start()
  const sql = postgres(`postgres://postgres@${server.getServerConn()}/postgres`, { max: 1, onnotice: () => {} })
  livePostgresOf(sql, {})
  const first = await sql.reserve()
  await first.unsafe(set)
  first.release()
  // The pool's one connection, with what the first reservation set.
  const second = await sql.reserve()
  const cell = await requestStore.run({ [REQUEST_CONTEXT]: { onClose() {} } }, () =>
    readLive(() => second`select v from p where id = ${1}`, 'the spec'),
  )
  let stale = 0
  cell.onStale(() => stale++)
  expect([...(cell.send() as unknown[])]).toEqual([{ v: 1 }])
  await second`update tenant.p set v = 5 where id = 1`
  second.release()
  await new Promise((resolve) => setTimeout(resolve, 50))
  expect(stale).toBe(1)
  await sql.end()
  await server.stop()
  await pglite.close()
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
  const pglite = await emptyPGlite()
  await pglite.exec(`create schema tenant;
    create table p (id int primary key, v int);
    create table tenant.p (id int primary key, v int);
    insert into p values (1, 2);
    insert into tenant.p values (1, 1);`)
  const server = new PGLiteSocketServer({ db: pglite, port: 0, maxConnections: 1 })
  await server.start()
  const sql = postgres(`postgres://postgres@${server.getServerConn()}/postgres`, { max: 1, onnotice: () => {} })
  livePostgresOf(sql, {})
  await sql`set search_path to public`
  await replace(sql)
  const staleReads: string[] = []
  for (const table of ['public.p', 'tenant.p']) {
    const cell = await requestStore.run({ [REQUEST_CONTEXT]: { onClose() {} } }, () =>
      readLive(() => sql.unsafe(`select v from ${table} where id = 1`), 'the spec'),
    )
    cell.send()
    cell.onStale(() => staleReads.push(table))
  }
  await sql`update p set v = 5 where id = 1`
  await new Promise((resolve) => setTimeout(resolve, 50))
  expect(staleReads).toEqual(['tenant.p'])
  await sql.end()
  await server.stop()
  await pglite.close()
})

it('asks the role of a transaction of a pool one of whose connections set its search_path, and watches its read', async () => {
  const pglite = await emptyPGlite()
  await pglite.exec('create table p (id int primary key, v int); insert into p values (1, 2)')
  const server = new PGLiteSocketServer({ db: pglite, port: 0, maxConnections: 2 })
  await server.start()
  const sql = postgres(`postgres://postgres@${server.getServerConn()}/postgres`, { max: 2, onnotice: () => {} })
  livePostgresOf(sql, {})
  await sql`set search_path to public`
  const transaction = () => sql.begin((tx) => [tx`select v from public.p`, tx`select 1 as one`])
  const cell = await requestStore.run({ [REQUEST_CONTEXT]: { onClose() {} } }, () => readLive(transaction, 'the spec'))
  let stale = 0
  cell.onStale(() => stale++)
  expect((cell.send() as unknown[][]).map((rows) => [...rows])).toEqual([[{ v: 2 }], [{ one: 1 }]])
  await sql`update p set v = 5 where id = 1`
  await new Promise((resolve) => setTimeout(resolve, 50))
  expect(stale).toBe(1)
  await sql.end()
  await server.stop()
  await pglite.close()
})

it('ends the queries of ours after a live read on a reserved connection before the app may release it', async () => {
  const pglite = await emptyPGlite()
  await pglite.exec('create table p (id int primary key, v int); insert into p values (1, 2)')
  const server = new PGLiteSocketServer({ db: pglite, port: 0, maxConnections: 1 })
  await server.start()
  const sql = postgres(`postgres://postgres@${server.getServerConn()}/postgres`, { max: 1, onnotice: () => {} })
  livePostgresOf(sql, {})
  const reserved = await sql.reserve()
  const cell = await requestStore.run({ [REQUEST_CONTEXT]: { onClose() {} } }, () =>
    readLive(() => reserved`select v from p where id = ${1}`, 'the spec'),
  )
  let stale = 0
  cell.onStale(() => stale++)
  expect([...(cell.send() as unknown[])]).toEqual([{ v: 2 }])
  reserved.release()
  // The pool's one connection, which ran the read.
  await sql`update p set v = 5 where id = 1`
  await new Promise((resolve) => setTimeout(resolve, 50))
  expect(stale).toBe(1)
  await sql.end()
  await server.stop()
  await pglite.close()
})

it("asks the role of a one-connection pool's diverged connection on it, and gives the connection back", async () => {
  const pglite = await emptyPGlite()
  await pglite.exec(`create table p (id int primary key, v int); insert into p values (1, 2);
    create function bump() returns void language plpgsql as $$ begin execute 'update p set v = v + 1'; end $$;`)
  const server = new PGLiteSocketServer({ db: pglite, port: 0, maxConnections: 1 })
  await server.start()
  const sql = postgres(`postgres://postgres@${server.getServerConn()}/postgres`, { max: 1, onnotice: () => {} })
  livePostgresOf(sql, {})
  // Its settings its own and its role unknown, a live read asks the role first, on the connection it then runs on.
  await sql`set search_path to public`
  await sql`reset role`
  const cell = await requestStore.run({ [REQUEST_CONTEXT]: { onClose() {} } }, () =>
    readLive(() => sql`select v from p where id = ${1}`, 'the spec'),
  )
  let stale = 0
  cell.onStale(() => stale++)
  expect([...(cell.send() as unknown[])]).toEqual([{ v: 2 }])
  // Its tables unnamed, the write runs in a transaction of ours, on the connection the read gave back.
  await sql`select bump()`
  await new Promise((resolve) => setTimeout(resolve, 50))
  expect(stale).toBe(1)
  await sql.end()
  await server.stop()
  await pglite.close()
})

it("loads the schema another client changed on the connection a one-connection pool's read reserved to ask its role", async () => {
  const pglite = await emptyPGlite()
  await pglite.exec('create table p (id int primary key, v int); insert into p values (1, 2)')
  const server = new PGLiteSocketServer({ db: pglite, port: 0, maxConnections: 2 })
  await server.start()
  const url = `postgres://postgres@${server.getServerConn()}/postgres`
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
  const reading = requestStore.run({ [REQUEST_CONTEXT]: { onClose() {} } }, () =>
    readLive(() => sql`select v from public.p where id = ${1}`, 'the spec'),
  )
  await reserving
  // Its role, once asked, answers for a schema that changed.
  await other`create table q (id int)`
  held.release()
  expect([...((await reading).send() as unknown[])]).toEqual([{ v: 2 }])
  expect([...(await sql`select 42 as x`)]).toEqual([{ x: 42 }])
  await Promise.all([sql.end(), other.end()])
  await server.stop()
  await pglite.close()
})

it('runs a live read asking its role before the statement the app sends after it on a one-connection pool', async () => {
  const pglite = await emptyPGlite()
  await pglite.exec('create table p (id int primary key, v int); insert into p values (1, 2)')
  const server = new PGLiteSocketServer({ db: pglite, port: 0, maxConnections: 1 })
  await server.start()
  const sql = postgres(`postgres://postgres@${server.getServerConn()}/postgres`, { max: 1, onnotice: () => {} })
  livePostgresOf(sql, {})
  await sql`reset all`
  const reading = requestStore.run({ [REQUEST_CONTEXT]: { onClose() {} } }, () =>
    readLive(() => sql`select current_setting('application_name') as setting, v from p where id = ${1}`, 'the spec'),
  )
  const setting = sql`set application_name to 'later'`
  const [cell] = await Promise.all([reading, setting])
  expect([...(cell.send() as unknown[])]).toEqual([{ setting: '', v: 2 }])
  await sql.end()
  await server.stop()
  await pglite.close()
})

it.each(['a reserved connection', 'a one-connection pool'])(
  "asks what a live read's literal means before a SET the app sends after it on %s changes it",
  async (on) => {
    const pglite = await emptyPGlite()
    await pglite.exec(`set time zone 'UTC'; create table tz (id int primary key, at timestamptz, v int);
      insert into tz values (1, '2026-01-01 12:00Z', 1)`)
    const server = new PGLiteSocketServer({ db: pglite, port: 0, maxConnections: 1 })
    await server.start()
    const sql = postgres(`postgres://postgres@${server.getServerConn()}/postgres`, { max: 1, onnotice: () => {} })
    livePostgresOf(sql, {})
    const connection = on === 'a reserved connection' ? await sql.reserve() : sql
    const read = () => connection`select id, v from tz where at = '2026-01-01 12:00'`
    const reading = requestStore.run({ [REQUEST_CONTEXT]: { onClose() {} } }, () => readLive(read, 'the spec'))
    const setting = connection`set time zone 'America/New_York'`
    const [cell] = await Promise.all([reading, setting])
    let stale = 0
    cell.onStale(() => stale++)
    expect([...(cell.send() as unknown[])]).toEqual([{ id: 1, v: 1 }])
    await connection`set time zone 'UTC'`
    await connection`update tz set v = 2 where id = 1`
    await new Promise((resolve) => setTimeout(resolve, 50))
    expect([...(await read())]).toEqual([{ id: 1, v: 2 }])
    expect(stale).toBe(1)
    if (connection !== sql) connection.release()
    await sql.end()
    await server.stop()
    await pglite.close()
  },
)
