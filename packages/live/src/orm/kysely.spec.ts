// Each kind of Kysely read ends with `.live()`, or runs with `live` in front of what runs it: it resolves to what the read
// gives, and goes stale only for a write to the rows it read.

import { Kysely, PostgresDialect, sql } from 'kysely'
import pg from 'pg'
import { expect, onTestFinished, test } from 'vitest'
import { checkReads } from '../test/checkReads.js'
import { servedPGlite } from '../test/pglite.js'
import { liveKysely } from './kyselyPostgres.js'

test('on Postgres', async () => {
  const { url, stop } = await servedPGlite(`
    CREATE TABLE todos (id integer PRIMARY KEY, list_id integer NOT NULL, text text NOT NULL);
    INSERT INTO todos VALUES (1, 1, 'dishes'), (2, 2, 'mail');`)
  const pool = new pg.Pool({ connectionString: url, max: 1 })
  onTestFinished(async () => {
    await pool.end()
    await stop()
  })
  type Todos = { todos: { id: number; list_id: number; text: string } }
  const db = liveKysely(new Kysely<Todos>({ dialect: new PostgresDialect({ pool }) }), pool)
  const texts = db.selectFrom('todos').select('text').where('list_id', '=', 1).orderBy('id', 'desc')
  const dishes = { text: 'dishes' }
  await expect(texts.where('id', '=', 9).live.executeTakeFirstOrThrow()).rejects.toThrow('no result')
  await checkReads(
    {
      select: [() => texts.live(), [dishes]],
      executeTakeFirst: [() => texts.live.executeTakeFirst(), dishes],
      executeTakeFirstOrThrow: [() => texts.live.executeTakeFirstOrThrow(), dishes],
      sql: [() => sql`SELECT text FROM todos WHERE list_id = ${1}`.live(db), [dishes]],
      'in a transaction': [
        () => db.transaction().execute((tx) => sql`SELECT text FROM todos WHERE list_id = 1`.live(tx)),
        [dishes],
      ],
    },
    (id, list_id) => db.insertInto('todos').values({ id, list_id, text: 'new' }).execute(),
  )
})
