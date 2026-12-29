// Statements that fail on Postgres after they wrote rows that stay, and those that leave nothing behind.

import type { Socket } from 'node:net'
import pg from 'pg'
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest'
import { settled, staleSignals } from '../../test/liveRead.js'
import { servedPGlite } from '../../test/pglite.js'
import { livePostgresOf } from './livePostgres.js'

const SETUP = `create table t (id int primary key, x int);
  create table other (id int primary key);
  create procedure half(int) language plpgsql as $$
    begin update t set x = 1 where id = $1; commit; perform 1 / 0; end $$;
  create procedure through(int) language plpgsql as $$ begin call half($1); end $$;
  create procedure whole(int) language plpgsql as $$ begin update t set x = 1 where id = $1; perform 1 / 0; end $$;
  create procedure adds_other(int) language sql as $$ insert into other values ($1) $$;`

let db: Awaited<ReturnType<typeof servedPGlite>>
let client: pg.Client
beforeAll(async () => {
  db = await servedPGlite(SETUP)
})
beforeEach(async () => {
  await db.pglite.exec('delete from t; delete from other; insert into t values (1, 0), (2, 0)')
  client = new pg.Client(db.url)
  livePostgresOf(client, {})
  await client.connect()
})
afterAll(() => db.stop())

/** What `texts`, sent one after the other whether they fail or not, leave of row 1, and how many stale signals its live
 *  read gets. */
async function sent(texts: (string | pg.QueryConfig)[]): Promise<{ x: number; stale: number }> {
  const read = 'select x from t where id = 1'
  const stale = await staleSignals(() => client.query(read))
  for (const text of texts) await client.query(text).catch(() => {})
  await settled()
  await client.end()
  const { rows } = await db.pglite.query<{ x: number }>(read)
  return { x: rows[0]?.x ?? Number.NaN, stale: stale() }
}

const WRITE = 'update t set x = 1 where id = 1'

describe('a statement that failed after a write that stays stales its reads', () => {
  it.each([
    { label: 'a text that committed it', texts: [`begin; ${WRITE}; commit; select 1 / 0`] },
    { label: "a text that committed the transaction's", texts: ['begin', WRITE, 'commit; select 1 / 0'] },
    { label: 'the statement after such a text', texts: ['begin', 'commit; select 1 / 0', WRITE] },
    {
      label: 'a text whose savepoint kept it',
      texts: ['begin', `${WRITE}; savepoint a; select 1 / 0`, 'rollback to a', 'commit'],
    },
    { label: 'a procedure that committed it', texts: ['call half(1)'] },
    { label: 'a procedure calling one that committed it', texts: ['call through(1)'] },
    { label: 'a block that committed it', texts: [`do $$ begin ${WRITE}; commit; perform 1 / 0; end $$`] },
  ])('$label', async ({ texts }) => {
    expect(await sent(texts)).toEqual({ x: 1, stale: 1 })
  })

  it('an answer the app fails to parse', async () => {
    const refuse = () => {
      throw new Error('Unreadable')
    }
    const text = { text: `${WRITE} returning x`, types: { getTypeParser: () => refuse } }
    expect(await sent([text])).toEqual({ x: 1, stale: 1 })
  })

  it('a commit whose answer never came', async () => {
    const stale = await staleSignals(() => client.query('select x from t where id = 1'))
    client.on('error', () => {})
    await client.query('begin')
    await client.query(WRITE)
    const committing = client.query('commit')
    const { stream } = (client as unknown as { connection: { stream: Socket } }).connection
    stream.pause()
    await db.pglite.query('select 1')
    stream.destroy()
    await expect(committing).rejects.toThrow()
    await settled()
    expect(stale()).toBe(1)
  })
})

describe('a statement that failed and left nothing stales no read', () => {
  it.each([
    { label: 'a write', texts: ['update t set x = 1 / 0'] },
    { label: 'a text', texts: [`begin; ${WRITE}; select 1 / 0`, 'rollback'] },
    { label: 'a procedure that commits nothing', texts: ['call whole(1)'] },
    { label: 'a procedure that would commit, in a transaction', texts: ['begin', 'call half(1)', 'rollback'] },
  ])('$label', async ({ texts }) => {
    expect(await sent(texts)).toEqual({ x: 0, stale: 0 })
  })
})

it('a procedure stales the reads of the tables it writes only', async () => {
  const others = await staleSignals(() => client.query('select id from other'))
  expect(await sent(['call adds_other(1)'])).toEqual({ x: 0, stale: 0 })
  expect(others()).toBe(1)
})
