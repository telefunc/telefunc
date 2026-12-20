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
