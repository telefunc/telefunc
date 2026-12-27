// libSQL on a local file: what a delete cascading through foreign keys tells the live reads, and writes at once through
// one client.

import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { createClient, type InArgs, type InStatement, type TransactionMode } from '@libsql/client'
import { afterEach, describe, expect, it } from 'vitest'
import { liveSqliteOf } from '../liveSqlite.js'
import { settled, staleSignals } from '../../../test/liveRead.js'

const folders: string[] = []
afterEach(() => {
  for (const folder of folders.splice(0)) rmSync(folder, { recursive: true, force: true })
})
/** A libSQL client on a new file. */
function fileClient(options: { intMode?: 'bigint' } = {}) {
  const folder = mkdtempSync(join(tmpdir(), 'live-libsql-'))
  folders.push(folder)
  return createClient({ url: `file:${join(folder, 'db')}`, ...options })
}

describe('a libSQL delete cascading two levels', () => {
  const SCHEMA = `create table users (id integer primary key);
    create table todos (id integer primary key, user_id integer references users on delete cascade);
    create table tags (id integer primary key, todo_id integer references todos on delete cascade);
    insert into users values (1), (2);
    insert into todos values (10, 1), (11, 1), (20, 2);
    insert into tags values (100, 10), (101, 11), (200, 20);`

  /** A live libSQL client on a new file with `SCHEMA`, the texts it executes, and a live read's stale signals. */
  async function cascading() {
    const client = fileClient()
    await client.executeMultiple(SCHEMA)
    const sent: string[] = []
    const execute = client.execute.bind(client)
    client.execute = (textOrStatement: InStatement, args?: InArgs) => {
      const statement = typeof textOrStatement === 'string' ? { sql: textOrStatement, args } : textOrStatement
      sent.push(statement.sql)
      return execute(statement)
    }
    const transaction = client.transaction.bind(client)
    client.transaction = async (mode?: TransactionMode) => {
      const tx = await transaction(mode)
      const txExecute = tx.execute.bind(tx)
      tx.execute = (statement) => {
        sent.push(typeof statement === 'string' ? statement : statement.sql)
        return txExecute(statement)
      }
      return tx
    }
    liveSqliteOf(client, {})
    const read = (text: string, id: number) =>
      staleSignals(async () => (await client.execute({ sql: text, args: [id] })).rows)
    return { client, sent, read }
  }

  it('stales only the reads of the rows it deletes', async () => {
    const { client, read } = await cascading()
    const [deleted, kept] = [
      await read('select * from tags where id = ?', 100),
      await read('select * from tags where id = ?', 200),
    ]
    await client.execute({ sql: 'delete from users where id = ?', args: [1] })
    await settled()
    expect((await client.execute('select id from tags')).rows.map((row) => row.id)).toEqual([200])
    expect([deleted(), kept()]).toEqual([1, 0])
    client.close()
  })

  it('is sent as without cascades while no live read reads their tables', async () => {
    const { client, sent, read } = await cascading()
    await read('select * from users where id = ?', 2)
    sent.length = 0
    await client.execute({ sql: 'delete from users where id = ?', args: [1] })
    // As libSQL sends a write without a RETURNING of its own: then what it changed.
    expect(sent).toEqual([
      'delete from users where id = ? RETURNING json_array(CASE WHEN typeof("id") IN (\'null\', \'integer\', \'real\') THEN CASE typeof("id") WHEN \'real\' THEN CASE WHEN CAST(printf(\'%!.17g\', "id") AS REAL) = "id" THEN printf(\'%!.17g\', "id") ELSE 0 END ELSE CAST("id" AS TEXT) END ELSE 0 END) AS "__live_0"',
      'SELECT CAST(changes() AS TEXT), CAST(last_insert_rowid() AS TEXT)',
    ])
    client.close()
  })
})

describe('numbers libSQL writes with 15 digits', () => {
  it.each([
    { where: 'amount < ?', arg: '0.30000000000000004', insert: '0.3', signals: 1 },
    { where: 'amount < ?', arg: 0.1 + 0.2, insert: '0.3', signals: 1 },
    { where: 'amount <> ?', arg: '0.30000000000000004', insert: '0.3', signals: 1 },
    { where: 'amount <> ?', arg: '19.990000000000002', insert: '19.99', signals: 1 },
    { where: 'amount = ?', arg: '0.3333333333333333', insert: '1.0 / 3', signals: 1 },
    { where: 'amount = ?', arg: '123.4500000000000001', insert: '123.45', signals: 1 },
    { where: 'amount = ?', arg: '19.99', insert: '20.0', signals: 0 },
    { where: 'id = ?', arg: '9007199254740993', insert: '9007199254740993', signals: 1 },
    { where: 'id = ?', arg: '9007199254740992', insert: '9007199254740993', signals: 0 },
    { where: 'id <> ?', arg: '', insert: '0', signals: 1 },
  ])(
    '$where with $arg gets $signals stale signal(s) from inserting $insert',
    async ({ where, arg, insert, signals }) => {
      const client = fileClient({ intMode: 'bigint' })
      await client.execute('create table m (id integer primary key, amount real)')
      liveSqliteOf(client, {})
      const text = `select * from m where ${where}`
      const stale = await staleSignals(async () => (await client.execute({ sql: text, args: [arg] })).rows)
      const column = where.split(' ')[0]
      await client.execute(`insert into m (${column}) values (${insert})`)
      await settled()
      expect((await client.execute({ sql: text, args: [arg] })).rows).toHaveLength(signals)
      expect(stale()).toBe(signals)
      client.close()
    },
  )
})

describe('libSQL bytes that are no UTF-8 text', () => {
  it('are written, and stale the reads of their row when they change, only then', async () => {
    const client = fileClient()
    await client.execute('create table t (id integer primary key, data blob)')
    liveSqliteOf(client, {})
    const bytes = (first: number) => new Uint8Array([first, 0, 1])
    await client.execute({ sql: 'insert into t values (1, ?)', args: [bytes(0xff)] })
    const read = (sql: string, args: Uint8Array[]) =>
      staleSignals(async () => (await client.execute({ sql, args })).rows)
    const stale = [
      await read('select * from t where id = 1', []),
      await read('select id from t where data = ?', [bytes(0xfe)]),
    ]
    await client.execute({ sql: 'update t set data = ? where id = 1', args: [bytes(0xff)] })
    await settled()
    expect(stale.map((signals) => signals())).toEqual([0, 0])
    await client.execute({ sql: 'update t set data = ? where id = 1', args: [bytes(0xfe)] })
    await settled()
    expect((await client.execute('select hex(data) as data from t')).rows).toMatchObject([{ data: 'FE0001' }])
    expect(stale.map((signals) => signals())).toEqual([1, 1])
    client.close()
  })
})

describe('two writes at once through one libSQL client', () => {
  it('both succeed, as without live', async () => {
    const run = async (live: boolean) => {
      const client = fileClient()
      await client.execute('create table t (id integer primary key, n integer)')
      if (live) liveSqliteOf(client, {})
      // The catalog loaded first: the writes meet each other, not its loading.
      await client.execute('select * from t')
      const results = await Promise.allSettled([
        client.execute('insert into t values (1, 1)'),
        client.execute('insert into t values (2, 2)'),
      ])
      const rows = (await client.execute('select id from t order by id')).rows.map((row) => row.id)
      client.close()
      return { results: results.map((result) => (result.status === 'fulfilled' ? 'ok' : String(result.reason))), rows }
    }
    const native = await run(false)
    expect(native).toEqual({ results: ['ok', 'ok'], rows: [1, 2] })
    expect(await run(true)).toEqual(native)
  })
})

describe('a libSQL upsert updating the row it conflicts with', () => {
  it.each([
    ['on a table without a primary key', 'create table t (email text unique, status text)'],
    ['assigning a new primary key', 'create table t (id integer primary key, email text unique, status text)'],
  ])('stales a read of the row it updated %s', async (_, schema) => {
    const client = fileClient()
    const withId = schema.includes('id integer')
    await client.executeMultiple(`${schema}; insert into t (email, status) values ('e', 'open')`)
    liveSqliteOf(client, {})
    const stale = await staleSignals(
      async () => (await client.execute("select email from t where status = 'open'")).rows,
    )
    const assigned = withId ? "status = 'closed', id = 7" : "status = 'closed'"
    await client.execute({
      sql: `insert into t (email, status) values (?, 'open') on conflict (email) do update set ${assigned}`,
      args: ['e'],
    })
    await settled()
    expect((await client.execute('select status from t')).rows.map((row) => row.status)).toEqual(['closed'])
    expect(stale()).toBe(1)
    client.close()
  })
})

describe('a libSQL update of a table with a generated column', () => {
  it.each([
    ['stales a read of the generated column it changes', 'select id from t where g = 2', 1],
    ['leaves a read of another row fresh', 'select g from t where id = 2', 0],
  ])('%s', async (_, text, expected) => {
    const client = fileClient()
    await client.executeMultiple(`create table t (id integer primary key, x int, g as (x + 1));
      insert into t (id, x) values (1, 1), (2, 2)`)
    liveSqliteOf(client, {})
    const stale = await staleSignals(async () => (await client.execute(text)).rows)
    // Its rows can't be read first: the old row is told by what the update doesn't assign.
    await client.execute('update t set x = 5 from (select 1 as k) s where t.id = s.k')
    await settled()
    expect((await client.execute('select g from t order by id')).rows.map((row) => row.g)).toEqual([6, 3])
    expect(stale()).toBe(expected)
    client.close()
  })
})

describe('a libSQL write after a WITH clause', () => {
  it('stales a read of the rows it writes', async () => {
    const client = fileClient()
    await client.executeMultiple("create table t (id integer primary key, x text); insert into t values (1, 'a')")
    liveSqliteOf(client, {})
    const stale = await staleSignals(async () => (await client.execute('select x from t where id = 2')).rows)
    await client.execute("with c (id, x) as (select 2, 'b') insert into t select * from c")
    await settled()
    expect((await client.execute('select x from t where id = 2')).rows).toMatchObject([{ x: 'b' }])
    expect(stale()).toBe(1)
    client.close()
  })
})

describe('a libSQL delete cascading once foreign keys were turned off and on again', () => {
  it('stales a read of the rows it cascades to', async () => {
    const client = fileClient()
    await client.executeMultiple(`create table users (id integer primary key);
      create table todos (id integer primary key, user_id integer references users on delete cascade);
      insert into users values (1); insert into todos values (10, 1)`)
    liveSqliteOf(client, {})
    // As a migration does.
    await client.execute('pragma foreign_keys = off')
    await client.execute('pragma foreign_keys = on')
    const stale = await staleSignals(async () => (await client.execute('select id from todos where id = 10')).rows)
    await client.execute('delete from users where id = 1')
    await settled()
    expect((await client.execute('select count(*) as n from todos')).rows).toMatchObject([{ n: 0 }])
    expect(stale()).toBe(1)
    client.close()
  })
})

describe('a libSQL delete changing rows through foreign keys', () => {
  it.each([
    {
      label: 'a key found ignoring case',
      schema: `create table people (id text collate nocase primary key);
        create table tickets (id integer primary key, owner text references people on delete cascade);
        insert into people values ('Alice'), ('Bob'); insert into tickets values (1, 'alice'), (2, 'Bob')`,
      reads: { 'select * from tickets where id = 1': 1, 'select * from tickets where id = 2': 0 },
    },
    {
      label: 'a row that loses two parents at once',
      schema: `create table people (id text primary key);
        create table tickets (id integer primary key, owner text references people on delete set null,
          reviewer text references people on delete set null);
        insert into people values ('Alice'); insert into tickets values (1, 'Alice', 'Alice')`,
      reads: {
        'select * from tickets where owner is null and reviewer is null': 1,
        'select * from tickets where id = 2': 0,
      },
    },
  ])('stales the reads of $label', async ({ schema, reads }) => {
    const client = fileClient()
    await client.executeMultiple(schema)
    liveSqliteOf(client, {})
    const watches = Object.keys(reads).map((read) => staleSignals(async () => (await client.execute(read)).rows))
    const stale = await Promise.all(watches)
    await client.execute("delete from people where id = 'Alice'")
    await settled()
    expect(stale.map((signals) => signals())).toEqual(Object.values(reads))
    client.close()
  })
})
