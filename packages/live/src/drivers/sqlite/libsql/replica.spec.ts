// An embedded replica of a libSQL server's database: a `sync()` brings it what other servers committed.

import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { type Client, createClient } from '@libsql/client'
import { afterAll, expect, it, vi } from 'vitest'
import { liveRead } from '../../../test/liveRead.js'
import { liveSqliteOf } from '../liveSqlite.js'

const folder = mkdtempSync(join(tmpdir(), 'live-libsql-replica-'))
afterAll(() => rmSync(folder, { recursive: true, force: true }))

async function fileOf(name: string): Promise<Client> {
  const client = createClient({ url: `file:${join(folder, name)}` })
  await client.executeMultiple(
    'create table t (id integer primary key, n integer); insert into t values (1, 1), (2, 1)',
  )
  return client
}

it("a live read on a replica hears of another server's write once it has the row", async () => {
  const [primary, replica] = [await fileOf('primary'), await fileOf('replica')]
  let failures = 1
  const write = replica.execute.bind(replica)
  replica.sync = async () => {
    if (failures-- > 0) throw new Error('the primary is out of reach')
    const { rows } = await primary.execute('select id, n from t')
    for (const { id, n } of rows) await write({ sql: 'update t set n = ? where id = ?', args: [n ?? null, id ?? null] })
    return undefined
  }
  for (const client of [primary, replica]) liveSqliteOf(client, { name: 'app' })
  const nOf = async (id: number) =>
    (await replica.execute({ sql: 'select n from t where id = ?', args: [id] })).rows[0]?.n
  const [first, second] = [await liveRead(() => nOf(1)), await liveRead(() => nOf(2))]
  await primary.execute('update t set n = 2 where id = 1')
  await vi.waitFor(() => expect(first.stale()).toBe(1))
  expect(await nOf(1)).toBe(2)
  expect(second.stale()).toBe(0)
  replica.close()
  primary.close()
})
