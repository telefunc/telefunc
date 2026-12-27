// libSQL on a server (Turso): what a write takes to be matched row by row, sent in as few requests as without live.

import { type Client, createClient, type InStatement } from '@libsql/client'
import { afterEach, describe, expect, it } from 'vitest'
import { liveRead, settled } from '../../../test/liveRead.js'
import { libsqlServer } from '../../../test/libsqlServer.js'
import { liveSqliteOf } from '../liveSqlite.js'

const SETUP = `create table users (id integer primary key, name text not null);
  create table todos (id integer primary key, user_id integer references users on delete cascade, title text);
  insert into users values (1, 'Bob'), (2, 'Eve');
  insert into todos values (10, 1, 'milk'), (20, 2, 'tea');`

const stops: (() => void)[] = []
afterEach(() => {
  for (const stop of stops.splice(0)) stop()
})
/** A client of a new server, wrapped when `live`, its catalog loaded. */
async function served({ live = true } = {}) {
  const server = libsqlServer(SETUP)
  const client = createClient(server.config)
  stops.push(() => {
    client.close()
    server.stop()
  })
  if (live) liveSqliteOf(client, {})
  await client.execute('select 1')
  server.requests()
  return { client, server }
}

/** How many stale signals the lists of Bob's todos and of Eve's get from `write`. */
async function signals(client: Client, write: () => Promise<unknown>): Promise<{ bob: number; eve: number }> {
  const todosOf = (userId: number) =>
    liveRead(async () => (await client.execute({ sql: 'select * from todos where user_id = ?', args: [userId] })).rows)
  const [bob, eve] = [await todosOf(1), await todosOf(2)]
  await write()
  await settled()
  return { bob: bob.stale(), eve: eve.stale() }
}

const UPDATE = "update todos set title = 'rice' where id = 10"

describe('a write to a libSQL server', () => {
  it.each([
    UPDATE,
    "insert into todos values (11, 1, 'rice')",
    "insert into todos values (10, 1, 'rice') on conflict (id) do update set title = excluded.title",
    'delete from users where id = 1',
  ])('stales the read of its rows only: %s', async (sql) => {
    const { client } = await served()
    expect(await signals(client, () => client.execute(sql))).toEqual({ bob: 1, eve: 0 })
  })

  it('takes one request, in and out of a batch', async () => {
    const { client, server } = await served()
    await client.execute(UPDATE)
    expect(server.requests()).toBe(1)
    await client.batch([UPDATE, UPDATE], 'write')
    expect(server.requests()).toBe(1)
  })

  it('answers, or fails, as without live', async () => {
    const statements: InStatement[] = [
      { sql: 'update todos set title = ? where user_id = ?', args: ['rice', 1] },
      "insert into users values (3, 'Ann')",
      "insert into users values (4, 'Joe') returning name",
      "insert into users values (1, 'Bob')",
      'update todos set id = 20 where id = 10',
    ]
    const answers = async (live: boolean) => {
      const { client } = await served({ live })
      const run = async (on: Pick<Client, 'execute'>) => {
        const got: unknown[] = []
        for (const statement of statements) got.push(await on.execute(statement).catch((err: unknown) => err))
        return got
      }
      const tx = await client.transaction('write')
      const inTransaction = await run(tx as Pick<Client, 'execute'>)
      await tx.rollback()
      return { inTransaction, alone: await run(client) }
    }
    expect(await answers(true)).toEqual(await answers(false))
  })
})

describe('a write whose answer a libSQL server never gave', () => {
  it.each([
    { label: 'alone', run: (client: Client) => client.execute(UPDATE) },
    { label: 'in a batch', run: (client: Client) => client.batch([UPDATE], 'write') },
  ])('stales the reads of its table: $label', async ({ run }) => {
    const { client, server } = await served()
    const write = async () => {
      server.loseAnswers()
      await expect(run(client)).rejects.toThrow()
    }
    expect(await signals(client, write)).toEqual({ bob: 1, eve: 1 })
  })

  it('stales them when its commit got none', async () => {
    const { client, server } = await served()
    const write = async () => {
      const tx = await client.transaction('write')
      await tx.execute(UPDATE)
      server.loseAnswers()
      await expect(tx.commit()).rejects.toThrow()
    }
    expect(await signals(client, write)).toEqual({ bob: 1, eve: 0 })
  })
})

describe('a transaction on a libSQL server', () => {
  it('stales the reads of its rows once it commits', async () => {
    const { client } = await served()
    const tx = await client.transaction('write')
    expect(await signals(client, () => tx.batch([UPDATE]))).toEqual({ bob: 0, eve: 0 })
    expect(await signals(client, () => tx.commit())).toEqual({ bob: 1, eve: 0 })
  })

  it('stales none when it rolls back', async () => {
    const { client } = await served()
    const rolledBack = async () => {
      const tx = await client.transaction('write')
      await tx.execute(UPDATE)
      await tx.rollback()
    }
    expect(await signals(client, rolledBack)).toEqual({ bob: 0, eve: 0 })
  })
})
