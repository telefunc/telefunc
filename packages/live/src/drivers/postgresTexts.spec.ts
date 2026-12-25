// A text of several statements on each Postgres driver: Postgres runs it in one transaction, so it runs a statement at
// a time in one, each captured as on its own, and gives the driver's own result.

import assert from 'node:assert'
import type { PGlite } from '@electric-sql/pglite'
import pg from 'pg'
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest'
import { isPostgresClient, livePostgresOf } from './postgres.js'
import { liveRead } from '../test/liveRead.js'
import { emptyPGlite, servedPGlite } from '../test/pglite.js'

type Driver = {
  /** Runs a text of several statements: the driver's result. */
  text(text: string): Promise<unknown>
  /** The rows of `t` with `id`. */
  read(id: number): Promise<unknown[]>
  /** The database itself, past the driver. */
  pglite: PGlite
  close(): Promise<void>
}

const SETUP = 'create table t (id int primary key, x text)'

/** A PGlite holding `t`, through `driver`; `live`: wrapped by `livePostgresOf()`. */
async function database(driver: string, live: boolean): Promise<Driver> {
  const wrapped = <T extends object>(client: T): T => {
    if (!live) return client
    assert(isPostgresClient(client))
    livePostgresOf(client, {})
    return client
  }
  if (driver === 'PGlite') {
    const pglite = await emptyPGlite()
    await pglite.exec(SETUP)
    const db = wrapped(pglite)
    const read = async (id: number) => (await db.query('select * from t where id = $1', [id])).rows
    return { text: (text) => db.exec(text), read, pglite, close: () => pglite.close() }
  }
  const { pglite, url, stop } = await servedPGlite(SETUP)
  const close = async (client: { end(): Promise<unknown> }) => {
    await client.end()
    await stop()
  }
  if (driver === 'pg') {
    const client = wrapped(new pg.Client(url))
    await client.connect()
    const read = async (id: number) => (await client.query('select * from t where id = $1', [id])).rows
    return { text: (text) => client.query(text), read, pglite, close: () => close(client) }
  }
  const { default: postgres } = await import(driver === 'postgres.js 3' ? 'postgres3' : 'postgres')
  // One connection: the server runs every connection on PGlite's one session, which a pool's would share.
  const sql = wrapped(postgres(url, { max: 1, onnotice: () => {} }))
  const read = async (id: number) => [...(await sql`select * from t where id = ${id}`)]
  return { text: (text) => sql.unsafe(text), read, pglite, close: () => close(sql) }
}

/** What a driver's result for a text holds: each statement's command, count and rows, as it groups them. */
function shapeOf(result: unknown): unknown {
  if (Array.isArray(result) && !('command' in result)) return result.map(shapeOf)
  const r = result as { command?: string; rowCount?: number; affectedRows?: number; count?: number; rows?: unknown[] }
  return {
    command: r.command,
    count: r.rowCount ?? r.affectedRows ?? r.count,
    rows: r.rows ?? [...(result as unknown[])],
  }
}

/** How many stale signals a live read of `t`'s row `id` gets from now on. */
async function signals(db: Driver, id: number): Promise<() => number> {
  const { stale } = await liveRead(() => db.read(id))
  return stale
}

describe.each(['PGlite', 'pg', 'postgres.js', 'postgres.js 3'])('a text of several statements on %s', (driver) => {
  let captured: Driver
  let native: Driver
  beforeAll(async () => {
    ;[captured, native] = await Promise.all([database(driver, true), database(driver, false)])
  })
  afterAll(() => Promise.all([captured.close(), native.close()]))
  beforeEach(async () => {
    const rows = "delete from t; insert into t values (1, 'a'), (2, 'a')"
    await Promise.all([captured.pglite.exec(rows), native.pglite.exec(rows)])
  })

  it.each([
    "update t set x = 'b' where id = 1; select 1",
    "set application_name to 'live'; update t set x = 'b' where id = 1",
  ])('stales only the reads of the rows it writes, and gives the result the driver gives: %s', async (text) => {
    const stale = await Promise.all([1, 2].map((id) => signals(captured, id)))
    const [result, expected] = [await captured.text(text), await native.text(text)]
    await new Promise((resolve) => setTimeout(resolve, 50))
    expect(stale.map((count) => count())).toEqual([1, 0])
    expect(shapeOf(result)).toEqual(shapeOf(expected))
    expect(await captured.read(1)).toMatchObject([{ id: 1, x: 'b' }])
  })

  it('undoes its first statement when its second fails, as Postgres does', async () => {
    await expect(captured.text("update t set x = 'b' where id = 1; insert into t values (2, 'z')")).rejects.toThrow()
    expect(await captured.read(1)).toMatchObject([{ id: 1, x: 'a' }])
  })
})
