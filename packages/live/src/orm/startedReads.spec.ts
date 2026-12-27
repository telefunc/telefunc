// A read runs as it would without this package, unless `.live()` is right behind it: then the run it started is the live one.

import { mkdtempSync, rmSync } from 'node:fs'
import { DatabaseSync, type SQLInputValue } from 'node:sqlite'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { defineContract, postgres17, postgresDriver } from '@prisma/orm-postgres/contract-builder'
import postgres from '@prisma/orm-postgres/runtime'
import { defineContract as defineSqliteContract, sqlite3_39, sqliteDriver } from '@prisma/orm-sqlite/contract-builder'
import sqlite from '@prisma/orm-sqlite/runtime'
import { Kysely, PostgresDialect, SqliteDialect } from 'kysely'
import pg from 'pg'
import { describe, expect, onTestFinished, test } from 'vitest'
import type { BroadcastTransport } from 'telefunc'
import type { LiveOptions } from '../engine/liveDatabase.js'
import type { LiveResult } from '../engine/liveQuery.js'
import { sendLive, settled } from '../test/liveRead.js'
import { servedPGlite } from '../test/pglite.js'
import { liveKysely as kyselyOnPostgres } from './kysely/postgres.js'
import { liveKysely as kyselyOnSqlite } from './kysely/sqlite.js'
import { livePrisma as prismaOnPostgres } from './prisma/postgres.js'
import { livePrisma as prismaOnSqlite } from './prisma/sqlite.js'

type Todos = { todos: { id: number; text: string } }
const SCHEMA = `
  CREATE TABLE todos (id integer PRIMARY KEY, text text NOT NULL);
  INSERT INTO todos VALUES (1, 'dishes');`
const DISHES = { id: 1, text: 'dishes' }

/** One ORM on one database: `first()` reads to-do 1, `missing()` fails; `sent` are the texts of its statements. */
type Orm = {
  first(): LiveResult<Promise<{ id: number; text: string } | null | undefined>>
  missing(): LiveResult<Promise<unknown>>
  add(id: number): PromiseLike<unknown>
  transaction<R>(run: (tx: Pick<Orm, 'first' | 'add'>) => Promise<R>): Promise<R>
  sent: string[]
}

const ORMS: Record<string, () => Promise<Orm>> = {
  async 'Kysely on Postgres'() {
    const { pool, sent } = await loggedPool()
    return kysely(kyselyOnPostgres(new Kysely<Todos>({ dialect: new PostgresDialect({ pool }) }), pool), sent)
  },
  'Kysely on SQLite': async () => kyselySqlite(),
  async 'Prisma on Postgres'() {
    const { pool, sent } = await loggedPool()
    const contract = defineContract(
      { requiredCapabilities: [...postgres17, ...postgresDriver] },
      ({ field, model, type }) => ({
        models: {
          Todo: model('Todo', {
            fields: { id: field.column(type.Int()).id(), text: field.column(type.String()) },
          }).sql({ table: 'todos' }),
        },
      }),
    )
    const db = prismaOnPostgres(postgres({ contract, pg: pool, verifyContractSignature: false }), pool)
    const reads = ({ Todo }: typeof db.orm.public) => ({
      first: () => Todo.first({ id: 1 }),
      add: (id: number) => Todo.create({ id, text: 'new' }),
    })
    return {
      ...reads(db.orm.public),
      missing: () => db.orm.public.Todo.firstOrThrow({ id: 9 }),
      transaction: (run) => db.transaction((tx) => run(reads(tx.orm.public))),
      sent,
    }
  },
  async 'Prisma on SQLite'() {
    const folder = mkdtempSync(join(tmpdir(), 'live-prisma-'))
    const path = join(folder, 'app.db')
    const setup = new DatabaseSync(path)
    setup.exec(SCHEMA)
    setup.close()
    const contract = defineSqliteContract(
      { requiredCapabilities: [...sqlite3_39, ...sqliteDriver] },
      ({ field, model, type }) => ({
        models: {
          Todo: model('Todo', {
            fields: { id: field.column(type.Int()).id(), text: field.column(type.String()) },
          }).sql({ table: 'todos' }),
        },
      }),
    )
    const sent: string[] = []
    const { prepare } = DatabaseSync.prototype
    const db = prismaOnSqlite(sqlite({ contract, path, verifyContractSignature: false }), path)
    const captured = DatabaseSync.prototype.prepare
    DatabaseSync.prototype.prepare = function (...args) {
      sent.push(args[0])
      return captured.apply(this, args)
    }
    onTestFinished(async () => {
      DatabaseSync.prototype.prepare = captured ?? prepare
      await db.close()
      rmSync(folder, { recursive: true })
    })
    const reads = ({ Todo }: typeof db.orm) => ({
      first: () => Todo.first({ id: 1 }),
      add: (id: number) => Todo.create({ id, text: 'new' }),
    })
    return {
      ...reads(db.orm),
      missing: () => db.orm.Todo.firstOrThrow({ id: 9 }),
      transaction: (run) => db.transaction((tx) => run(reads(tx.orm))),
      sent,
    }
  },
}

function kyselySqlite(options: LiveOptions = {}): Orm {
  const database = new DatabaseSync(':memory:')
  onTestFinished(() => database.close())
  database.exec(SCHEMA)
  const sent: string[] = []
  const prepare = (text: string) => {
    sent.push(text)
    const statement = database.prepare(text)
    return {
      reader: statement.columns().length > 0,
      all: (values: readonly unknown[]) => statement.all(...(values as SQLInputValue[])),
      run: (values: readonly unknown[]) => statement.run(...(values as SQLInputValue[])),
      iterate: (values: readonly unknown[]) => statement.iterate(...(values as SQLInputValue[])),
    }
  }
  const dialect = new SqliteDialect({ database: { prepare, close: () => database.close() } })
  return kysely(kyselyOnSqlite(new Kysely<Todos>({ dialect }), database, options), sent)
}

function kysely(db: ReturnType<typeof kyselyOnPostgres<Todos>>, sent: string[]): Orm {
  const reads = (db: ReturnType<typeof kyselyOnPostgres<Todos>>) => ({
    first: () => db.selectFrom('todos').selectAll().where('id', '=', 1).executeTakeFirst(),
    add: (id: number) => db.insertInto('todos').values({ id, text: 'new' }).execute(),
  })
  return {
    ...reads(db),
    missing: () => db.selectFrom('todos').selectAll().where('id', '=', 9).executeTakeFirstOrThrow(),
    transaction: (run) => db.transaction().execute((tx) => run(reads(tx))),
    sent,
  }
}

/** A pool whose clients tell what they are sent. */
async function loggedPool() {
  const { url, stop } = await servedPGlite(SCHEMA)
  const pool = new pg.Pool({ connectionString: url, max: 1 })
  onTestFinished(async () => {
    await pool.end()
    await stop()
  })
  const sent: string[] = []
  pool.on('connect', (client) => {
    const query = client.query.bind(client) as (...args: unknown[]) => unknown
    Object.assign(client, {
      query(...args: unknown[]) {
        const [config] = args
        sent.push(typeof config === 'string' ? config : (config as { text: string }).text)
        return query(...args)
      },
    })
  })
  return { pool, sent }
}

const READ = /^select.*from\W.*todos/is
const ADD = /^insert/i
const kindsOf = (texts: string[]) =>
  texts.flatMap((text) => (READ.test(text) ? ['read'] : ADD.test(text) ? ['add'] : []))

describe.each(Object.keys(ORMS))('%s', (name) => {
  const open = async () => {
    const orm = await ORMS[name]!()
    // The schema is loaded, and Prisma connected.
    await orm.first()
    orm.sent.length = 0
    return orm
  }

  test('sends a plain read nobody awaits', async () => {
    const orm = await open()
    void orm.first()
    await settled()
    expect(kindsOf(orm.sent)).toEqual(['read'])
  })

  test('sends the reads and writes of a transaction in the order they were called', async () => {
    const orm = await open()
    await orm.transaction((tx) => Promise.all([tx.first(), tx.add(2), tx.first(), tx.add(3)]))
    expect(kindsOf(orm.sent)).toEqual(['read', 'add', 'read', 'add'])
    orm.sent.length = 0
    await sendLive(() =>
      orm.transaction(async (tx) => {
        const [live] = await Promise.all([tx.first().live(), tx.add(4), tx.first(), tx.add(5)])
        return live
      }),
    )
    expect(kindsOf(orm.sent)).toEqual(['read', 'add', 'read', 'add'])
  })

  test('sends one statement for a live read', async () => {
    const orm = await open()
    const { sent } = await sendLive(() => orm.first().live())
    expect(sent).toEqual(DISHES)
    expect(kindsOf(orm.sent)).toEqual(['read'])
  })

  test('refuses .live() on a read that was sent already, and a second one', async () => {
    const orm = await open()
    const late = async () => {
      const read = orm.first()
      await read
      return await read.live()
    }
    await expect(sendLive(late)).rejects.toThrow('this read was sent already')
    const twice = async () => {
      const read = orm.first()
      const live = await read.live()
      await read.live()
      return live
    }
    await expect(sendLive(twice)).rejects.toThrow('this read was sent already')
  })

  test('rejects a live read once', async () => {
    const orm = await open()
    // Vitest fails on a rejection nobody handles: the read's own.
    await expect(sendLive(() => orm.missing().live())).rejects.toThrow()
    await expect(orm.missing()).rejects.toThrow()
    await settled()
  })
})

test("runs a live read again when another server's change may have been missed", async () => {
  const listened = Promise.withResolvers<void>()
  const transport: BroadcastTransport = {
    listen: () => ({ opened: listened.promise, unsubscribe() {} }),
    listenBinary: () => () => {},
    send: () => ({ seq: 0, timestamp: 0 }),
    sendBinary: () => ({ seq: 0, timestamp: 0 }),
  }
  const orm = kyselySqlite({ transport })
  const live = sendLive(() => orm.first().live())
  await settled()
  expect(kindsOf(orm.sent)).toEqual(['read'])
  listened.resolve()
  expect((await live).sent).toEqual(DISHES)
  expect(kindsOf(orm.sent)).toEqual(['read', 'read'])
})
