import { AsyncLocalStorage } from 'node:async_hooks'
import Database from 'better-sqlite3'
import { eq } from 'drizzle-orm'
import { drizzle } from 'drizzle-orm/better-sqlite3'
import { integer, sqliteTable, text } from 'drizzle-orm/sqlite-core'
import pg from 'pg'
import { REQUEST_CONTEXT, type BroadcastTransport } from 'telefunc'
import { describe, expect, it } from 'vitest'
import * as drizzlePostgres from '@telefunc/live/drizzle/postgres'
import * as drizzleSqlite from '@telefunc/live/drizzle/sqlite'
import type { LiveCell } from '../live/live.js'
import { isPostgresClient, livePostgresOf } from './postgres.js'

const store = ((globalThis as any)._telefunc['context/context.ts'].asyncStore ??= new AsyncLocalStorage())

// Nothing connects: a client's database is what its configuration names.
const pool = (url: string, options?: string) => livePostgresOf(new pg.Pool({ connectionString: url, options }), {})

describe('the live database of a Postgres client', () => {
  it('is the one of the clients before it on the same database', () => {
    const first = pool('postgres://app@one.example:5432/shop')
    expect(pool('postgres://app@one.example:5432/shop')).toBe(first)
    expect(livePostgresOf(new pg.Client({ connectionString: 'postgres://app@one.example/shop' }), {})).toBe(first)
  })
  it("isn't the one of another database's clients", () => {
    const first = pool('postgres://app@two.example:5432/shop')
    expect(pool('postgres://app@two.example:5432/billing')).not.toBe(first)
    expect(pool('postgres://app@two.example:5433/shop')).not.toBe(first)
    expect(pool('postgres://app@other.example:5432/shop')).not.toBe(first)
  })
  it("isn't the one of another user's clients", () => {
    expect(pool('postgres://admin@three.example:5432/shop')).not.toBe(pool('postgres://app@three.example:5432/shop'))
  })
  it("isn't the one of clients whose sessions start as another role or with another search_path", () => {
    const first = pool('postgres://app@four.example:5432/shop')
    const tenant = pool('postgres://app@four.example:5432/shop', '-c role=tenant')
    expect(tenant).not.toBe(first)
    expect(pool('postgres://app@four.example:5432/shop', '-c role=tenant')).toBe(tenant)
    expect(pool('postgres://app@four.example:5432/shop', '-c search_path=bb')).not.toBe(first)
  })
})

describe('a SQLite database passed as a Postgres client', () => {
  const t = sqliteTable('t', { id: integer('id').primaryKey(), x: text('x') })
  const bunSqlite = { prepare() {}, exec() {}, transaction() {}, query() {} }

  it("isn't one, and wrapping it fails with a pointer to the SQLite import", () => {
    const sqlite = new Database(':memory:')
    for (const client of [sqlite, bunSqlite]) {
      expect(isPostgresClient(client)).toBe(false)
      expect(() => drizzlePostgres.liveDrizzle({ $client: client } as never)).toThrow(
        /\[Wrong Usage\].*import liveDrizzle from '@telefunc\/live\/drizzle\/sqlite'/,
      )
    }
    sqlite.close()
  })

  it('is left as it was: the SQLite wrapper then captures its statements', async () => {
    const sqlite = new Database(':memory:')
    sqlite.exec("create table t (id integer primary key, x text); insert into t values (1, 'a')")
    expect(() => drizzlePostgres.liveDrizzle(drizzle({ client: sqlite }) as never)).toThrow(/Wrong Usage/)
    const db = drizzleSqlite.liveDrizzle(drizzle({ client: sqlite }))
    const rows = (await store.run({ [REQUEST_CONTEXT]: { onClose() {} } }, () =>
      db.select().from(t).live(),
    )) as LiveCell<unknown[]>
    let stale = 0
    rows.onStale(() => stale++)
    expect(rows.send()).toEqual([{ id: 1, x: 'a' }])
    db.update(t).set({ x: 'b' }).where(eq(t.id, 1)).run()
    await new Promise((resolve) => setTimeout(resolve, 50))
    expect(stale).toBe(1)
    sqlite.close()
  })
})

describe('a better-sqlite3 database', () => {
  it('announces nothing when pragma() reads a setting, and a write row by row after it set temp_store, however spelled', async () => {
    const sqlite = new Database(':memory:')
    sqlite.exec("create table t (id integer primary key, x text); insert into t values (1, 'a'), (2, 'b')")
    let published = 0
    const transport = {
      listen: () => () => {},
      listenBinary: () => () => {},
      send: () => ({ seq: ++published, timestamp: 0 }),
      sendBinary: () => ({ seq: 0, timestamp: 0 }),
    } as unknown as BroadcastTransport
    const db = drizzleSqlite.liveDrizzle(drizzle({ client: sqlite }), { transport })
    const t = sqliteTable('t', { id: integer('id').primaryKey(), x: text('x') })
    /** Sends a live read of row 1 and one of row 2, and counts each one's stale signals. */
    const watched = async () => {
      const stale = [0, 0]
      for (const id of [1, 2]) {
        const rows = (await store.run({ [REQUEST_CONTEXT]: { onClose() {} } }, () =>
          db.select().from(t).where(eq(t.id, id)).live(),
        )) as LiveCell<unknown[]>
        rows.onStale(() => stale[id - 1]!++)
        rows.send()
      }
      return stale
    }
    const settled = () => new Promise((resolve) => setTimeout(resolve, 50))
    const unchanged = await watched()
    expect(sqlite.pragma('user_version', { simple: true })).toBe(0)
    expect(sqlite.pragma('data_version', { simple: true })).toBe(1)
    await settled()
    expect([published, ...unchanged]).toEqual([0, 0, 0])
    // Each changes the setting: SQLite deletes the TEMP schema only then.
    for (const [setting, value] of [
      ['temp_store = MEMORY', 2],
      ['"temp_store" = FILE', 1],
      ['main."TEMP_STORE"(MEMORY)', 2],
      ["'temp_store' = FILE", 1],
    ] as const) {
      const stale = await watched()
      expect(sqlite.pragma(setting)).toEqual([])
      expect(sqlite.pragma('temp_store', { simple: true })).toBe(value)
      db.update(t).set({ x: setting }).where(eq(t.id, 1)).run()
      await settled()
      expect(stale).toEqual([1, 0])
    }
    sqlite.close()
  })
})
