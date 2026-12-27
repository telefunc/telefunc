// Each kind of Kysely read ends with `.live()`: it resolves to what the read gives, and goes stale only for a write to the
// rows it read.

import { DatabaseSync, type SQLInputValue } from 'node:sqlite'
import { Kysely, PostgresDialect, sql, SqliteDialect } from 'kysely'
import pg from 'pg'
import { expect, onTestFinished, test } from 'vitest'
import { checkReads } from '../../test/checkReads.js'
import { servedPGlite } from '../../test/pglite.js'
import { liveKysely as livePostgres } from './postgres.js'
import { liveKysely as liveSqlite } from './sqlite.js'

type Todos = { todos: { id: number; list_id: number; text: string } }
const SCHEMA = `
  CREATE TABLE todos (id integer PRIMARY KEY, list_id integer NOT NULL, text text NOT NULL);
  INSERT INTO todos VALUES (1, 1, 'dishes'), (2, 2, 'mail');`

test('on Postgres', async () => {
  const { url, stop } = await servedPGlite(SCHEMA)
  const pool = new pg.Pool({ connectionString: url, max: 1 })
  onTestFinished(async () => {
    await pool.end()
    await stop()
  })
  await checkKysely(livePostgres(new Kysely<Todos>({ dialect: new PostgresDialect({ pool }) }), pool))
})

test('on SQLite, through node:sqlite', async () => {
  const database = new DatabaseSync(':memory:')
  onTestFinished(() => database.close())
  database.exec(SCHEMA)
  // What Kysely needs of a database: better-sqlite3's methods.
  const prepare = (text: string) => {
    const statement = database.prepare(text)
    return {
      reader: statement.columns().length > 0,
      all: (values: readonly unknown[]) => statement.all(...(values as SQLInputValue[])),
      run: (values: readonly unknown[]) => statement.run(...(values as SQLInputValue[])),
      iterate: (values: readonly unknown[]) => statement.iterate(...(values as SQLInputValue[])),
    }
  }
  const dialect = new SqliteDialect({ database: { prepare, close: () => database.close() } })
  await checkKysely(liveSqlite(new Kysely<Todos>({ dialect }), database))
})

async function checkKysely(db: ReturnType<typeof livePostgres<Todos>>) {
  const texts = db.selectFrom('todos').select('text').where('list_id', '=', 1).orderBy('id', 'desc')
  const dishes = { text: 'dishes' }
  await expect(texts.where('id', '=', 9).executeTakeFirstOrThrow().live()).rejects.toThrow('no result')
  await checkReads(
    {
      execute: [() => texts.execute().live(), [dishes]],
      executeTakeFirst: [() => texts.executeTakeFirst().live(), dishes],
      executeTakeFirstOrThrow: [() => texts.executeTakeFirstOrThrow().live(), dishes],
      sql: [() => sql`SELECT text FROM todos WHERE list_id = ${1}`.execute(db).live(), { rows: [dishes] }],
      'in a transaction': [
        () => db.transaction().execute((tx) => sql`SELECT text FROM todos WHERE list_id = 1`.execute(tx).live()),
        { rows: [dishes] },
      ],
    },
    (id, list_id) => db.insertInto('todos').values({ id, list_id, text: 'new' }).execute(),
  )
}
