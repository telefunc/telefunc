import assert from 'node:assert'
import { PGlite } from '@electric-sql/pglite'
import { citext } from '@electric-sql/pglite/contrib/citext'
import { eq, isNull, sql } from 'drizzle-orm'
import { integer, pgTable } from 'drizzle-orm/pg-core'
import { drizzle } from 'drizzle-orm/pglite'
import type { BroadcastTransport } from 'telefunc'
import { describe, expect, it, vi } from 'vitest'
import { liveDrizzle } from '@telefunc/live/drizzle/postgres'
import { livePostgresOf } from './livePostgres.js'
import { liveRead, sendLive, settled } from '../../test/liveRead.js'
import { emptyPGlite } from '../../test/pglite.js'

/** A live read of `text`, as a telefunction runs one: its rows, and how many stale signals it got since. */
async function watched(pglite: PGlite, text: string) {
  const { sent, stale } = await liveRead(() => pglite.query(text))
  return { rows: sent.rows, stale }
}

/** Runs `text`, then waits for the stale signals it sends. A read goes stale once: count its signals after each write
 *  that may make it stale. */
async function written(pglite: PGlite, text: string): Promise<void> {
  await pglite.query(text)
  await settled()
}

/** Gives `pglite` the catalog of Postgres 17, whose `RETURNING` has no `OLD`. */
function asPostgres17(pglite: PGlite): void {
  const query = pglite.query.bind(pglite)
  pglite.query = (async (...args: Parameters<typeof query>) => {
    const result = await query(...args)
    const row = result.rows[0]
    if (Array.isArray(row) && typeof row[0] === 'string')
      row[0] = row[0].replace(/"serverVersion" : \d+/, '"serverVersion" : 170000')
    return result
  }) as typeof query
}

describe('PGlite capture', () => {
  // The tenant sees only row 1, so a write captured with a widened `RETURNING` would update row 1 only.
  it('plans a write after the role change queued before it', async () => {
    const pglite = await emptyPGlite()
    await pglite.exec(`create table items (id int primary key, value text);
      insert into items values (1, 'before'), (2, 'before');
      create role tenant;
      alter table items enable row level security;
      create policy see on items for select using (id = 1);
      create policy change on items for update using (true) with check (true);
      grant select, update on items to tenant;`)
    const db = liveDrizzle(drizzle(pglite))
    const updated = await db.transaction(async (tx) => {
      const [, update] = await Promise.all([
        tx.execute(sql`set local role tenant`),
        tx.execute(sql`update items set value = 'after'`),
      ])
      return update.affectedRows
    })
    expect(updated).toBe(2)
    expect((await pglite.query('select id, value from items order by id')).rows).toEqual([
      { id: 1, value: 'after' },
      { id: 2, value: 'after' },
    ])
    await pglite.close()
  })

  it('refetches the pages of the rows a transaction writes with its `sql`', async () => {
    const pglite = await emptyPGlite()
    await pglite.exec('create table items (id int primary key, value int); insert into items values (1, 0), (2, 0)')
    livePostgresOf(pglite, {})
    const first = await watched(pglite, 'select * from items where id = 1')
    const second = await watched(pglite, 'select * from items where id = 2')
    await pglite.transaction((tx) => tx.sql`update items set value = ${1} where id = ${1}`)
    await settled()
    expect([first.stale(), second.stale()]).toEqual([1, 0])
    await pglite.close()
  })

  it('refetches a page a row enters as its row-level security policy lets it in', async () => {
    const pglite = await emptyPGlite()
    await pglite.exec(`create table items (id int primary key, team int);
      insert into items values (1, 1), (2, 2), (3, 1);
      create role tenant;
      alter table items enable row level security;
      create policy see on items for select using (team = 1);
      grant select on items to tenant;`)
    liveDrizzle(drizzle(pglite))
    await pglite.query('set role tenant')
    const { sent, stale } = await liveRead(
      async () => (await pglite.query('select id from items order by id limit 5')).rows,
    )
    expect(sent).toEqual([{ id: 1 }, { id: 3 }])
    await pglite.query('reset role')
    await pglite.query('update items set team = 1 where id = 2')
    await settled()
    expect(stale()).toBe(1)
    await pglite.close()
  })

  it('refetches only the pages of the users whose row-level security policy sees the row written', async () => {
    const pglite = await emptyPGlite()
    livePostgresOf(pglite, {})
    await pglite.exec(`create table notes (id int primary key, owner text);
      insert into notes values (1, 'ada'), (2, 'bob');
      create role member;
      grant select on notes to member;
      create function me() returns text language sql stable
        return nullif(current_setting('app.user', true), '');`)
    // As a migration of the app's, one statement after the other.
    await pglite.query('alter table notes enable row level security')
    await pglite.query('create policy own on notes for select to member using (owner = (select me()))')
    const notesOf = (user: string) =>
      liveRead(() =>
        pglite.transaction(async (tx) => {
          await tx.query('set local role member')
          await tx.query("select set_config('app.user', $1, true)", [user])
          return (await tx.query('select id from notes')).rows
        }),
      )
    const [ada, bob] = [await notesOf('ada'), await notesOf('bob')]
    expect([ada.sent, bob.sent]).toEqual([[{ id: 1 }], [{ id: 2 }]])
    await written(pglite, "insert into notes values (3, 'bob')")
    expect([ada.stale(), bob.stale()]).toEqual([0, 1])
    // One moved from one user to the other reaches both.
    const bobNow = await notesOf('bob')
    await written(pglite, "update notes set owner = 'bob' where id = 1")
    expect([ada.stale(), bobNow.stale()]).toEqual([1, 1])
    await pglite.close()
  })

  it('announces nothing a ROLLBACK TO undid, past 10,000 changes', async () => {
    const pglite = await emptyPGlite()
    await pglite.exec(
      'create table t (id int primary key, x int); insert into t select i, 0 from generate_series(1, 10002) i',
    )
    livePostgresOf(pglite, {})
    const { stale } = await liveRead(() => pglite.query('select * from t where id = 1'))
    // Two statements: one changing more than 10,000 rows changes its table whole on its own.
    const updates = ['update t set x = 1 where id between 2 and 5002', 'update t set x = 1 where id > 5002']
    for (const text of ['begin', 'savepoint s', ...updates, 'rollback to s', 'commit']) await pglite.query(text)
    await settled()
    expect(stale()).toBe(0)
    await pglite.close()
  })
})

describe('a transaction updating a table of 16 partitions', () => {
  // Each row it updates is a change to the table and to each partition, which may hold it.
  it.each([9_999, 10_000, 10_001])(
    'announces its %i rows once committed, and nothing once rolled back',
    async (count) => {
      const pglite = await emptyPGlite()
      const partitions = Array.from(
        { length: 16 },
        (_, i) => `create table weekly_${i} partition of weekly for values from (${i * 1000}) to (${(i + 1) * 1000});`,
      )
      await pglite.exec(`create table weekly (id int primary key, v int) partition by range (id); ${partitions.join(' ')}
        insert into weekly select i, 0 from generate_series(1, 10001) i;
        create table other (id int primary key); insert into other values (1);`)
      livePostgresOf(pglite, {})
      const weekly = await watched(pglite, 'select * from weekly where id = 1')
      const other = await watched(pglite, 'select * from other where id = 1')
      const update = `update weekly set v = v + 1 where id <= ${count}`
      for (const text of ['begin', update]) await pglite.query(text)
      await written(pglite, 'rollback')
      expect([weekly.stale(), other.stale()]).toEqual([0, 0])
      for (const text of ['begin', update]) await pglite.query(text)
      await written(pglite, 'commit')
      expect([weekly.stale(), other.stale()]).toEqual([1, 0])
      await pglite.close()
    },
    30_000,
  )
})

describe('a live read on a transport confirming its listeners later', () => {
  it('runs once more once they are confirmed, and stops listening to its table once the client lets go', async () => {
    const pglite = await emptyPGlite()
    await pglite.exec('create table p (id int primary key, v int); insert into p values (1, 2)')
    const listens: string[] = []
    const listening = new Set<string>()
    const confirmations: (() => void)[] = []
    const transport: BroadcastTransport = {
      listen(key: string) {
        listens.push(key)
        listening.add(key)
        const { promise, resolve } = Promise.withResolvers<void>()
        confirmations.push(resolve)
        return { opened: promise, unsubscribe: () => listening.delete(key) }
      },
      listenBinary: () => () => {},
      send: () => ({ seq: 0, timestamp: 0 }),
      sendBinary: () => ({ seq: 0, timestamp: 0 }),
    }
    livePostgresOf(pglite, { transport })
    const reading = liveRead(() => pglite.query('select * from p where id = 1'))
    await vi.waitFor(() => expect(confirmations).toHaveLength(2))
    for (const confirm of confirmations) confirm()
    const { sent, release } = await reading
    expect(sent.rows).toEqual([{ id: 1, v: 2 }])
    // The run once confirmed listens on the subscriptions the first run started.
    expect(listens.map((key) => key.split(':').at(-1))).toEqual(['*', 'public.p'])
    release()
    await settled()
    expect([...listening].map((key) => key.split(':').at(-1))).toEqual(['*'])
    await pglite.close()
  })
})

describe('a live read in a transaction', () => {
  it.each([
    ['repeatable read', 1],
    ['read committed', 0],
  ])('at %s gets %d stale signals for a change since its first statement', async (level, signals) => {
    const pglite = await emptyPGlite()
    await pglite.exec('create table t (id int primary key, x int); insert into t values (1, 0), (2, 0)')
    const live = livePostgresOf(pglite, {})
    const read = (id: number) => watched(pglite, `select x from t where id = ${id}`)
    await Promise.all([read(1), read(2)])
    await pglite.query(`begin isolation level ${level}`)
    await pglite.query('select 1')
    // Another connection's.
    live.statementFor({}, 'update t set x = 1 where id = 1', []).succeeded([['["1","1"]', '["1","0"]']])
    const [changed, other] = [await read(1), await read(2)]
    await pglite.query('commit')
    await settled()
    expect([changed.stale(), other.stale()]).toEqual([signals, 0])
    await pglite.close()
  })
})

describe('two in-memory PGlite databases', () => {
  it("don't announce a write to one to the other's reads", async () => {
    const [one, other] = await Promise.all([emptyPGlite(), emptyPGlite()])
    for (const pglite of [one, other]) {
      await pglite.exec("create table t (id int primary key, x text); insert into t values (1, 'a')")
      livePostgresOf(pglite, {})
    }
    const { stale } = await liveRead(() => one.query('select * from t where id = 1'))
    await other.query("update t set x = 'b' where id = 1")
    await settled()
    expect(stale()).toBe(0)
    await one.query("update t set x = 'b' where id = 1")
    await settled()
    expect(stale()).toBe(1)
    await Promise.all([one.close(), other.close()])
  })
})

describe('two hosts of one database', () => {
  it("forget their catalog once the other's schema change commits", async () => {
    const [one, other] = await Promise.all([emptyPGlite(), emptyPGlite()])
    const lives = []
    for (const pglite of [one, other]) {
      await pglite.exec('create table t (id int primary key)')
      lives.push(livePostgresOf(pglite, { name: 'one database' }))
    }
    const [, othersLive] = lives
    assert(othersLive)
    // A live read listens to the other host's changes.
    ;(await watched(other, 'select * from t where id = 1')).rows
    await one.query('select * from t')
    expect(othersLive.isReady()).toBe(true)
    await written(one, 'alter table t add column x text')
    expect(othersLive.isReady()).toBe(false)
    await Promise.all([one.close(), other.close()])
  })
})

describe('a transaction setting its search_path LOCAL, as an app with a schema per tenant does', () => {
  it("reads and writes its tenant's tables, and leaves the other reads' names as they were", async () => {
    const pglite = await emptyPGlite()
    await pglite.exec(`
      create schema tenant_a;
      create schema tenant_b;
      create table tenant_a.items (id int primary key, x text);
      create table tenant_b.items (id int primary key, x text);
      create table public.items (id int primary key, x text);
      insert into tenant_a.items values (1, 'a'), (2, 'a');
      insert into tenant_b.items values (1, 'b'), (2, 'b');
      insert into public.items values (1, 'p'), (2, 'p');`)
    livePostgresOf(pglite, {})
    const inTenant = (tenant: string, text: string, values: unknown[] = []) =>
      pglite.transaction(async (tx) => {
        await tx.query(`set local search_path to ${tenant}`)
        return await tx.query(text, values)
      })
    const inTransaction = await liveRead(() => inTenant('tenant_a', 'select * from items where id = $1', [1]))
    expect(inTransaction.sent.rows).toEqual([{ id: 1, x: 'a' }])
    const qualified = await watched(pglite, 'select * from tenant_a.items where id = 1')
    const unqualified = await watched(pglite, 'select * from items where id = 1')
    expect(unqualified.rows).toEqual([{ id: 1, x: 'p' }])
    // A first read of a table goes stale once the other servers' changes to it can reach this one.
    await settled()
    const sinceNow = [inTransaction.stale, qualified.stale, unqualified.stale].map((count) => {
      const before = count()
      return () => count() - before
    })
    const since = () => sinceNow.map((counted) => counted())
    await inTenant('tenant_b', "update items set x = 'z' where id = 1")
    await written(pglite, "update items set x = 'z' where id = 2")
    expect(since()).toEqual([0, 0, 0])
    // A read in a transaction asks its parameter's value there, in a savepoint of ours: another row's change leaves it.
    await inTenant('tenant_a', "update items set x = 'z' where id = 2")
    await settled()
    expect(since()).toEqual([0, 0, 0])
    await inTenant('tenant_a', "update items set x = 'z' where id = 1")
    await settled()
    expect(since()).toEqual([1, 1, 0])
    await pglite.close()
  })
})

describe('a table of one name in two schemas, which a role or a search_path tells apart', () => {
  // Sessions start with `"$user", public`: `p` is `public.p` for the login, `tenant.p` for the role `tenant`.
  const SCHEMA = `create role tenant;
    create schema tenant;
    create table p (id int primary key, v int);
    create table tenant.p (id int primary key, v int);
    insert into p values (1, 2);
    insert into tenant.p values (1, 1);
    grant usage on schema tenant to tenant;
    grant select, update on p, tenant.p to tenant;
    set search_path to "$user", public;`

  it.each([
    ['SET ROLE', ['set role tenant', 'update p set v = 22 where id = 1', 'reset role']],
    ['set_config()', ["select set_config('role', 'tenant', false)", 'update p set v = 22 where id = 1', 'reset role']],
    ['SET LOCAL ROLE', ['begin', 'set local role tenant', 'update p set v = 22 where id = 1', 'commit']],
  ])('watches the table a name means after %s', async (_, texts) => {
    const pglite = await emptyPGlite()
    await pglite.exec(SCHEMA)
    livePostgresOf(pglite, {})
    const read = await watched(pglite, 'select * from tenant.p where id = 1')
    for (const text of texts) await pglite.query(text)
    await written(pglite, 'select 1')
    expect((await pglite.query('select v from tenant.p')).rows).toEqual([{ v: 22 }])
    expect(read.stale()).toBe(1)
    await pglite.close()
  })

  // Postgres skips a schema of the `search_path` the role may not use.
  it.each([
    ['may not use', '', 'public.p', 'tenant.p'],
    ['may use', 'grant usage on schema tenant to tenant;', 'tenant.p', 'public.p'],
  ])('watches the table a search_path names for a role that %s its first schema', async (_, usage, meant, other) => {
    const pglite = await emptyPGlite()
    await pglite.exec(`create role tenant;
      create schema tenant;
      create table p (id int primary key, v int);
      create table tenant.p (id int primary key, v int);
      insert into p values (1, 2);
      insert into tenant.p values (1, 1);
      grant select, update on p, tenant.p to tenant;
      ${usage}`)
    livePostgresOf(pglite, {})
    for (const text of ['set search_path to tenant, public', 'set role tenant']) await pglite.query(text)
    await written(pglite, 'select 1')
    const read = await watched(pglite, 'select * from p where id = 1')
    expect(read.rows).toEqual([{ id: 1, v: meant === 'public.p' ? 2 : 1 }])
    await pglite.query('reset role')
    await written(pglite, `update ${other} set v = 5`)
    expect(read.stale()).toBe(0)
    await written(pglite, `update ${meant} set v = 6`)
    expect(read.stale()).toBe(1)
    await pglite.close()
  })

  it('watches the table a name means once the catalog loaded on a session with a search_path of its own', async () => {
    const pglite = await emptyPGlite()
    await pglite.exec(SCHEMA)
    livePostgresOf(pglite, {})
    // The schema change makes the next statement load the catalog again, with the session's `search_path`.
    for (const text of [
      'set search_path to tenant',
      'create table q (id int)',
      'select 1',
      'set search_path to default',
    ])
      await pglite.query(text)
    const read = await watched(pglite, 'select * from public.p where id = 1')
    await written(pglite, 'update p set v = 5 where id = 1')
    expect((await pglite.query('select v from public.p')).rows).toEqual([{ v: 5 }])
    expect(read.stale()).toBe(1)
    await pglite.close()
  })
})

describe('identical live reads on one PGlite', () => {
  const READ = 'select id, done from todos order by id'

  /** A wrapped PGlite counting the reads of `todos` that reach it; `hold()` delays the results of those after it. */
  async function counting() {
    const pglite = await emptyPGlite()
    await pglite.exec(`
      create table todos (id int primary key, done bool);
      insert into todos values (1, false);
      create view every_todo as select * from todos;`)
    let reads = 0
    let held: Promise<void> | undefined
    const query = pglite.query.bind(pglite)
    pglite.query = (async (...args: Parameters<typeof query>) => {
      const reading = /from (todos|every_todo)/.test(args[0])
      if (reading) reads++
      const until = reading ? held : undefined
      const result = await query(...args)
      await until
      return result
    }) as typeof query
    livePostgresOf(pglite, {})
    const live = (text = READ) => liveRead(() => pglite.query(text))
    return { pglite, live, reads: () => reads, hold: (until: Promise<void> | undefined) => (held = until) }
  }

  it.each([
    ['a table', READ],
    ['a view', 'select id, done from every_todo order by id'],
  ])('share one read of %s', async (_, text) => {
    const { pglite, live, reads } = await counting()
    const lives = await Promise.all(Array.from({ length: 10 }, () => live(text)))
    expect(reads()).toBe(1)
    for (const each of lives) expect(each.sent.rows).toEqual([{ id: 1, done: false }])
    await pglite.close()
  })

  it("share once a request's transaction that set a setting LOCAL ended", async () => {
    const { pglite, live, reads } = await counting()
    await pglite.transaction(async (tx) => tx.query("select set_config('app.user_id', '1', true)"))
    await Promise.all(Array.from({ length: 10 }, () => live()))
    expect(reads()).toBe(1)
    await pglite.close()
  })

  it("don't share across a write between them", async () => {
    const { pglite, live, reads, hold } = await counting()
    const released = Promise.withResolvers<void>()
    hold(released.promise)
    const first = live()
    while (reads() === 0) await new Promise((resolve) => setTimeout(resolve, 1))
    hold(undefined)
    await pglite.query('update todos set done = true where id = 1')
    const next = live()
    // Joined, it would wait for the first one's result.
    setTimeout(released.resolve, 50)
    expect((await next).sent.rows).toEqual([{ id: 1, done: true }])
    expect(reads()).toBe(2)
    expect((await first).sent.rows).toEqual([{ id: 1, done: false }])
    await pglite.close()
  })
})

describe('a delete cascading two levels on PGlite', () => {
  const SCHEMA = `create table users (id int primary key);
    create table todos (id int primary key, user_id int references users on delete cascade);
    create table tags (id int primary key, todo_id int references todos on delete cascade);
    insert into users values (1), (2);
    insert into todos values (10, 1), (11, 1), (20, 2);
    insert into tags values (100, 10), (101, 11), (200, 20);`

  /** A live PGlite with `SCHEMA`, the texts sent to it, and how many stale signals each of `reads` gets. */
  async function cascading(reads: string[]) {
    const pglite = await emptyPGlite()
    await pglite.exec(SCHEMA)
    const sent: string[] = []
    const query = pglite.query.bind(pglite)
    pglite.query = ((text: string, ...rest: []) => {
      sent.push(text)
      return query(text, ...rest)
    }) as typeof query
    const live = livePostgresOf(pglite, {})
    const watches = await Promise.all(reads.map((read) => watched(pglite, read)))
    return { pglite, live, sent, stale: () => watches.map((watch) => watch.stale()) }
  }

  it('stales only the reads of the rows it deletes', async () => {
    const { pglite, stale } = await cascading([
      'select * from tags where id = 100',
      'select * from tags where id = 200',
    ])
    await pglite.query('delete from users where id = $1', [1])
    await settled()
    expect(stale()).toEqual([1, 0])
    await pglite.close()
  })

  it('stales the read, fetched while it ran, of a row it deletes that was inserted meanwhile', async () => {
    const { pglite, live } = await cascading(['select * from tags where id = 100'])
    // Sent on a connection of its own: it reads its cascades, then waits for the insert's transaction.
    const deleting = live.statementFor({}, 'delete from users where id = 1', [])
    await pglite.query('insert into tags values (102, 10)')
    const { stale } = await watched(pglite, 'select * from tags where id = 102')
    deleting.succeeded([['["1"]', '[["10","1"],["11","1"]]', '[["100","10"],["101","11"]]']])
    await settled()
    expect(stale()).toBe(1)
    await pglite.close()
  })

  it('is sent as without cascades while no live read reads their tables', async () => {
    const { pglite, sent } = await cascading(['select * from users where id = 2'])
    await pglite.query('delete from users where id = $1', [1])
    expect(sent.filter((text) => text.startsWith('delete'))).toEqual([
      'delete from users where id = $1 RETURNING to_json(ARRAY["users"."id"::text]::text[])::text AS "__live_0"',
    ])
    await pglite.close()
  })
})

describe('a delete leaving rows without a parent on PGlite', () => {
  it.each([
    {
      label: 'a row that loses two parents at once',
      schema: `create table people (id int primary key);
        create table tickets (id int primary key, owner int references people on delete set null,
          reviewer int references people on delete set null);
        insert into people values (1); insert into tickets values (1, 1, 1)`,
      reads: {
        'select * from tickets where owner is null and reviewer is null': 1,
        'select * from tickets where id = 2': 0,
      },
    },
    {
      label: 'a column generated from the key',
      schema: `create table people (id int primary key);
        create table tickets (id int primary key, owner int references people on delete set null,
          open boolean generated always as (owner is null) stored);
        insert into people values (1); insert into tickets values (1, 1)`,
      reads: { 'select * from tickets where open': 1, 'select * from tickets where id = 2': 0 },
    },
    {
      label: 'a column a trigger sets',
      schema: `create table people (id int primary key);
        create table tickets (id int primary key, owner int references people on delete set null, open boolean);
        create function opens() returns trigger language plpgsql as 'begin new.open := new.owner is null; return new; end';
        create trigger opens before update on tickets for each row execute function opens();
        insert into people values (1); insert into tickets values (1, 1, false)`,
      reads: { 'select * from tickets where open': 1 },
    },
    {
      label: 'a key of another collation than the one it references',
      schema: `create table people (id text collate "C" primary key);
        create table tickets (id int primary key, owner text collate "POSIX" references people on delete set null);
        insert into people values ('1'), ('2'); insert into tickets values (1, '1')`,
      reads: { 'select * from tickets where owner is null': 1, 'select * from tickets where id = 2': 0 },
    },
  ])('stales the reads of $label', async ({ schema, reads }) => {
    const pglite = await emptyPGlite()
    await pglite.exec(schema)
    livePostgresOf(pglite, {})
    const watches = await Promise.all(Object.keys(reads).map((read) => watched(pglite, read)))
    await written(pglite, "delete from people where id = '1'")
    expect(watches.map((watch) => watch.stale())).toEqual(Object.values(reads))
    await pglite.close()
  })
})

describe('a live read calling a SQL function of the app', () => {
  it.each([
    ['its AS text', (table: string) => `as 'select count(*)::int from ${table}'`],
    ['its SQL-standard body', (table: string) => `return (select count(*)::int from ${table})`],
  ])('watches the tables %s reads, as defined now', async (_, body) => {
    const define = (table: string) => `create or replace function n() returns int language sql stable ${body(table)}`
    const pglite = await emptyPGlite()
    await pglite.exec(`create table a (id int); create table b (id int); create table c (id int); ${define('a')}`)
    livePostgresOf(pglite, {})
    const before = await watched(pglite, 'select n()')
    await written(pglite, 'insert into c values (1)')
    expect(before.stale()).toBe(0)
    await written(pglite, 'insert into a values (1)')
    expect(before.stale()).toBe(1)
    await written(pglite, define('b'))
    const after = await watched(pglite, 'select n()')
    await written(pglite, 'insert into a values (2)')
    expect(after.stale()).toBe(0)
    await written(pglite, 'insert into b values (1)')
    expect(after.stale()).toBe(1)
    await pglite.close()
  })
})

describe("a live read of a view or a table whose policy calls the app's SQL function", () => {
  it('watches the tables a view calls it to read', async () => {
    const pglite = await emptyPGlite()
    await pglite.exec(`
      create table source (id int);
      create table c (id int);
      insert into source values (1);
      create function n() returns int language sql stable as 'select count(*)::int from source';
      create view v as select n() as n;`)
    livePostgresOf(pglite, {})
    const read = await watched(pglite, 'select * from v')
    expect(read.rows).toEqual([{ n: 1 }])
    await written(pglite, 'insert into c values (1)')
    expect(read.stale()).toBe(0)
    await written(pglite, 'insert into source values (2)')
    expect(read.stale()).toBe(1)
    expect((await pglite.query('select * from v')).rows).toEqual([{ n: 2 }])
    await pglite.close()
  })

  it('watches the tables a row-level security policy calls a security definer function to read', async () => {
    const pglite = await emptyPGlite()
    await pglite.exec(`
      create table items (id int);
      create table flags (ok bool);
      create table c (id int);
      insert into items values (1);
      insert into flags values (true);
      create function allowed() returns bool language sql stable security definer as 'select ok from flags';
      alter table items enable row level security;
      create policy tenant_reads on items for select using (allowed());
      create role tenant;
      grant select on items to tenant;`)
    livePostgresOf(pglite, {})
    await pglite.query('set role tenant')
    const read = await watched(pglite, 'select * from items')
    expect(read.rows).toEqual([{ id: 1 }])
    await pglite.query('reset role')
    await written(pglite, 'insert into c values (1)')
    expect(read.stale()).toBe(0)
    await written(pglite, 'update flags set ok = false')
    expect(read.stale()).toBe(1)
    await pglite.query('set role tenant')
    expect((await pglite.query('select * from items')).rows).toEqual([])
    await pglite.close()
  })
})

describe('a live read by a role that may read only some columns of its table', () => {
  it('reads as written, and goes stale on a write to the table', async () => {
    const pglite = await emptyPGlite()
    await pglite.exec(`create table n (id int primary key, x int, secret text);
      insert into n values (1, 1, 'a');
      create role tenant;
      grant select (x) on n to tenant;`)
    livePostgresOf(pglite, {})
    await pglite.query('set role tenant')
    const read = await watched(pglite, 'select x from n')
    expect(read.rows).toEqual([{ x: 1 }])
    await pglite.query('reset role')
    await written(pglite, 'update n set x = 2 where id = 1')
    expect(read.stale()).toBe(1)
    await pglite.close()
  })
})

describe('identical live reads reaching a volatile function', () => {
  /** A PGlite holding `schema`, connected as `role` when given: the app's role from the start, as a `SET ROLE` would
   *  keep identical reads from sharing anyway. */
  async function database(schema: string, role: string | undefined): Promise<PGlite> {
    const owner = await emptyPGlite()
    await owner.exec(schema)
    if (!role) return owner
    const loadDataDir = await owner.dumpDataDir('none')
    await owner.close()
    const pglite = new PGlite({ loadDataDir, username: role })
    await pglite.waitReady
    return pglite
  }

  it.each([
    ['through a view', "create view tick as select nextval('seq')::int as n", 'select * from tick', undefined],
    [
      "through an aggregate's transition function",
      `create function step(int, int) returns int language sql volatile as 'select $1 + nextval(''seq'')::int';
       create aggregate total(int) (sfunc = step, stype = int, initcond = '0');
       create table one (id int);
       insert into one values (1);`,
      'select total(id) from one',
      undefined,
    ],
    [
      'through a row-level security policy',
      `create table items (id int);
       insert into items values (1);
       alter table items enable row level security;
       create policy counted on items for select using (nextval('seq') > 0);
       create role tenant;
       grant select on items to tenant;
       grant usage, select on sequence seq to tenant;`,
      'select * from items',
      // Postgres applies a policy to a role that isn't the table's owner.
      'tenant',
    ],
  ])('run each, %s', async (_, schema, text, role) => {
    const pglite = await database(`create sequence seq; ${schema}`, role)
    livePostgresOf(pglite, {})
    await Promise.all([watched(pglite, text), watched(pglite, text)])
    expect((await pglite.query('select last_value::int as n from seq')).rows).toEqual([{ n: 2 }])
    await pglite.close()
  })
})

describe('a read calling a SQL function of the app that writes', () => {
  it.each([
    ['in the statement', 'select bump()'],
    ['through a view', 'select * from bumped'],
    ['through an aggregate', 'select total(id) from one'],
  ])('announces what the function writes, called %s', async (_, text) => {
    const pglite = await emptyPGlite()
    await pglite.exec(`
      create table counters (id int primary key, n int);
      insert into counters values (1, 0);
      create function bump() returns int language sql volatile as
        'update counters set n = n + 1 where id = 1 returning n';
      create view bumped as select bump() as n;
      create function step(int, int) returns int language sql volatile as
        'update counters set n = n + 1 where id = 1 returning $1 + $2';
      create aggregate total(int) (sfunc = step, stype = int, initcond = '0');
      create table one (id int);
      insert into one values (1);`)
    livePostgresOf(pglite, {})
    const read = await watched(pglite, 'select * from counters')
    await written(pglite, text)
    expect((await pglite.query('select n from counters')).rows).toEqual([{ n: 1 }])
    expect(read.stale()).toBe(1)
    await pglite.close()
  })
})

describe('a read calling a STABLE function of the app', () => {
  it('announces what the functions it calls write, and only that', async () => {
    const pglite = await emptyPGlite()
    await pglite.exec(`
      create table settled (id int primary key, n int);
      insert into settled values (1, 0);
      create table c (id int);
      create function settle() returns void language sql as $f$ update settled set n = n + 1 $f$;
      create function settle_stably() returns void language sql stable as $f$ select settle() $f$;`)
    livePostgresOf(pglite, {})
    const reads = await Promise.all([watched(pglite, 'select n from settled'), watched(pglite, 'select * from c')])
    await written(pglite, 'select settle_stably()')
    expect((await pglite.query('select n from settled')).rows).toEqual([{ n: 1 }])
    expect(reads.map((read) => read.stale())).toEqual([1, 0])
    await pglite.close()
  })

  it('stays a read when the functions it calls write nothing', async () => {
    const pglite = await emptyPGlite()
    await pglite.exec(`
      create function shout(t text) returns text language sql stable as $f$ select upper(t) $f$;
      create function greet(t text) returns text language sql stable as $f$ select shout(t) || '!' $f$;`)
    livePostgresOf(pglite, {})
    const read = await watched(pglite, "select greet('hi') as g")
    expect(read.rows).toEqual([{ g: 'HI!' }])
    await pglite.close()
  })

  it('announces what functions calling each other write', async () => {
    const pglite = await emptyPGlite()
    await pglite.exec(`
      create table counters (id int primary key, n int);
      insert into counters values (1, 0);
      create table c (id int);
      create function ping(depth int) returns int language plpgsql stable as $f$
        begin if depth > 0 then perform pong(depth - 1); end if; return depth; end $f$;
      create function pong(depth int) returns int language plpgsql as $f$
        begin
          update counters set n = n + 1 where id = 1;
          if depth > 0 then perform ping(depth - 1); end if;
          return depth;
        end $f$;`)
    livePostgresOf(pglite, {})
    const reads = await Promise.all([watched(pglite, 'select n from counters'), watched(pglite, 'select * from c')])
    await written(pglite, 'select ping(3)')
    expect((await pglite.query('select n from counters')).rows).toEqual([{ n: 2 }])
    expect(reads.map((read) => read.stale())).toEqual([1, 0])
    await pglite.close()
  })

  // A view calling a writer reaches its tables' readers; a read of helpers reading no table reaches no view.
  it.each([
    ['SQL', `create function shout(t text) returns text language sql stable as $f$ select upper(t) $f$`],
    [
      'PL/pgSQL',
      `create function shout(t text) returns text language plpgsql stable as $f$ begin return upper(t); end $f$`,
    ],
  ])('stays a read through %s helpers while a view of the app writes', async (_, shout) => {
    const pglite = await emptyPGlite()
    await pglite.exec(`
      create table a (n int);
      insert into a values (0);
      create function writer() returns int language sql as $f$ update a set n = n + 1 returning n $f$;
      create view written as select writer() as n;
      ${shout};
      create function greet(t text) returns text language sql stable as $f$ select shout(t) || '!' $f$;`)
    livePostgresOf(pglite, {})
    expect((await watched(pglite, "select greet('hi') as g")).rows).toEqual([{ g: 'HI!' }])
    await pglite.close()
  })
})

describe('a read calling a function of the app that writes a table with side effects', () => {
  const bodies = [
    ['a BEGIN ATOMIC body', 'begin atomic update a set n = n + 1 where id = 1; select 1; end'],
    ['an AS text', 'as $f$ update a set n = n + 1 where id = 1; select 1 $f$'],
  ] as const
  const calls = [
    ['in the statement', 'select bump()'],
    ['through a STABLE function', 'select bump_stably()'],
    ['through a view', 'select * from bumped'],
  ] as const
  it.each(bodies.flatMap(([bodyName, body]) => calls.map(([call, text]) => [bodyName, call, body, text] as const)))(
    "announces what the table's trigger writes, with %s, called %s",
    async (_, __, body, text) => {
      const pglite = await emptyPGlite()
      await pglite.exec(`
        create table a (id int primary key, n int);
        insert into a values (1, 0);
        create table b (id int primary key, n int);
        insert into b values (1, 0);
        create table c (id int);
        create function log_a() returns trigger language plpgsql as $f$
          begin update b set n = n + 1; return new; end $f$;
        create trigger a_logged after update on a for each row execute function log_a();
        create function bump() returns int language sql ${body};
        create function bump_stably() returns int language sql stable as $f$ select bump() $f$;
        create view bumped as select bump();`)
      livePostgresOf(pglite, {})
      const reads = await Promise.all(['a', 'b', 'c'].map((table) => watched(pglite, `select * from ${table}`)))
      await written(pglite, text)
      expect((await pglite.query('select n from b')).rows).toEqual([{ n: 1 }])
      expect(reads.map((read) => read.stale())).toEqual([1, 1, 0])
      await pglite.close()
    },
  )

  it('announces the rows its delete cascades to', async () => {
    const pglite = await emptyPGlite()
    await pglite.exec(`
      create table a (id int primary key);
      insert into a values (1);
      create table b (id int references a (id) on delete cascade);
      insert into b values (1);
      create table c (id int);
      create function empty_a() returns void language sql begin atomic delete from a; end;`)
    livePostgresOf(pglite, {})
    const reads = await Promise.all(['a', 'b', 'c'].map((table) => watched(pglite, `select * from ${table}`)))
    await written(pglite, 'select empty_a()')
    expect((await pglite.query('select * from b')).rows).toEqual([])
    expect(reads.map((read) => read.stale())).toEqual([1, 1, 0])
    await pglite.close()
  })
})

describe('a SQL function of the app with a SQL-standard body', () => {
  // Its tables named, a call runs as sent: in no transaction of ours that reads its locks to learn them.
  it('announces what its BEGIN ATOMIC body writes, as the catalog names it', async () => {
    const pglite = await emptyPGlite()
    await pglite.exec(`
      create table a (id int primary key, n int);
      insert into a values (1, 0);
      create table c (id int);
      create function bump() returns void language sql begin atomic update a set n = n + 1 where id = 1; end;`)
    let transactions = 0
    const transaction = pglite.transaction.bind(pglite)
    pglite.transaction = ((...args: Parameters<typeof transaction>) => {
      transactions++
      return transaction(...args)
    }) as typeof transaction
    livePostgresOf(pglite, {})
    const reads = await Promise.all([watched(pglite, 'select n from a'), watched(pglite, 'select * from c')])
    await written(pglite, 'select bump()')
    expect(reads.map((read) => read.stale())).toEqual([1, 0])
    expect(transactions).toBe(0)
    await pglite.close()
  })

  it('stays a read when its RETURN body writes nothing', async () => {
    const pglite = await emptyPGlite()
    await pglite.exec(`
      create table a (id int);
      insert into a values (1);
      create function n() returns int language sql stable return (select count(*)::int from a);`)
    livePostgresOf(pglite, {})
    expect((await watched(pglite, 'select n()')).rows).toEqual([{ n: 1 }])
    await pglite.close()
  })
})

describe('a live read reaching a PL/pgSQL function of the app that only reads', () => {
  it.each([
    ['called in the statement', 'select read_n() as n'],
    ['through a view', 'select * from readable'],
  ])('watches what it reads, %s', async (_, text) => {
    const pglite = await emptyPGlite()
    await pglite.exec(`
      create table counters (id int primary key, n int);
      insert into counters values (1, 0);
      create function read_n() returns int language plpgsql as
        'begin return (select n from counters where id = 1); end';
      create view readable as select read_n() as n;`)
    livePostgresOf(pglite, {})
    const read = await watched(pglite, text)
    expect(read.rows).toEqual([{ n: 0 }])
    await written(pglite, 'update counters set n = 5')
    expect(read.stale()).toBe(1)
    await pglite.close()
  })

  it('watches what it reads, through a row-level security policy calling a security definer one', async () => {
    const pglite = await emptyPGlite()
    await pglite.exec(`
      create table members (uid int);
      insert into members values (1);
      create table items (id int, owner int);
      insert into items values (7, 1);
      create function is_member(o int) returns bool language plpgsql security definer as
        'begin return exists (select 1 from members where uid = o); end';
      alter table items enable row level security;
      create policy members_only on items for select using (is_member(owner));
      create role tenant;
      grant select on items to tenant;`)
    livePostgresOf(pglite, {})
    await pglite.query('set role tenant')
    const read = await watched(pglite, 'select id from items')
    await pglite.query('reset role')
    expect(read.rows).toEqual([{ id: 7 }])
    await written(pglite, 'delete from members')
    expect(read.stale()).toBe(1)
    await pglite.close()
  })
  // The cursor's query reads `a`, which the function's body doesn't name.
  it('watches every table when it fetches from a cursor passed to it', async () => {
    const pglite = await emptyPGlite()
    await pglite.exec(`
      create table a (n int);
      insert into a values (10);
      create function read_cursor(c refcursor) returns int language plpgsql stable as $f$
        declare n int;
        begin fetch next from c into n; return n; end $f$;`)
    livePostgresOf(pglite, {})
    await pglite.exec('declare data cursor with hold for select n from a')
    const read = await watched(pglite, "select read_cursor('data') as n")
    await pglite.exec('close data')
    expect(read.rows).toEqual([{ n: 10 }])
    await written(pglite, 'update a set n = 20')
    expect(read.stale()).toBe(1)
    await pglite.close()
  })
})

describe('a live read reaching a PL/pgSQL function of the app returning rows or columns', () => {
  it.each([
    [
      'rows through RETURN QUERY',
      'returns setof items',
      'begin return query select * from items where active; end',
      [{ id: 1, active: true }],
    ],
    [
      'rows through RETURN NEXT',
      'returns setof items',
      'declare r items; begin for r in select * from items where active loop return next r; end loop; end',
      [{ id: 1, active: true }],
    ],
    [
      'a column of its RETURNS TABLE',
      'returns table (item int)',
      'begin item := (select max(id) from items where active); return next; end',
      [{ item: 1 }],
    ],
    ['an OUT parameter', '', 'begin item := (select max(id) from items where active); end', [{ item: 1 }]],
  ])(
    'watches what it reads, returning %s, through a view and called in the statement',
    async (_, result, body, rows) => {
      const pglite = await emptyPGlite()
      const parameters = result ? '()' : '(out item int)'
      await pglite.exec(`
      create table items (id int primary key, active bool);
      insert into items values (1, true), (2, false);
      create function active_items${parameters} ${result} language plpgsql as $f$ ${body} $f$;
      create view active as select * from active_items();`)
      livePostgresOf(pglite, {})
      const reads = await Promise.all([
        watched(pglite, 'select * from active'),
        watched(pglite, 'select * from active_items()'),
      ])
      expect(reads.map((read) => read.rows)).toEqual([rows, rows])
      await written(pglite, 'update items set active = true where id = 2')
      expect(reads.map((read) => read.stale())).toEqual([1, 1])
      await pglite.close()
    },
  )
})

describe('a live read calling an aggregate of the app', () => {
  it.each([
    ["Postgres's own", 'numeric_mul'],
    ['a SQL function reading no table', 'times'],
  ])('watches the table it aggregates, through %s as its transition function', async (_, transition) => {
    const pglite = await emptyPGlite()
    await pglite.exec(`
      create table a (n numeric);
      create table c (id int);
      create function times(numeric, numeric) returns numeric language sql immutable as 'select $1 * $2';
      create aggregate product(numeric) (sfunc = ${transition}, stype = numeric, initcond = '1');`)
    livePostgresOf(pglite, {})
    const read = await watched(pglite, 'select product(n) from a')
    await written(pglite, 'insert into c values (1)')
    expect(read.stale()).toBe(0)
    await written(pglite, 'insert into a values (2)')
    expect(read.stale()).toBe(1)
    await pglite.close()
  })
})

describe('a transaction writing through a rule, a default and a trigger of the app', () => {
  it('stales the reads of what they and a trigger calling one write, not every read', async () => {
    const pglite = await emptyPGlite()
    await pglite.exec(`
      create table t (id int primary key, x text);
      insert into t values (1, 'a'), (2, 'a');
      create table audit (id serial primary key, what text);
      create table counters (id int primary key, n int);
      insert into counters values (1, 0);
      create function next_n() returns int language sql as 'update counters set n = n + 1 where id = 1 returning n';
      create table events (id serial primary key, kind text, seq int default next_n());
      create rule audited as on insert to events do also insert into audit (what) values ('event ' || new.kind);
      create table settled (n int);
      insert into settled values (0);
      create function settle() returns void language sql as 'update settled set n = n + 1';
      create function settled_event() returns trigger language plpgsql as 'begin perform settle(); return null; end';
      create trigger settles after insert on events for each row execute function settled_event();`)
    livePostgresOf(pglite, {})
    const live = async (text: string) => (await liveRead(() => pglite.query(text))).stale
    const reads = await Promise.all([
      live('select x from t where id = 1'),
      live('select x from t where id = 2'),
      // The app inserts into audit too: its row doesn't stand for the rule's.
      live(`select what from audit where what like 'event%'`),
      live('select n from counters'),
      live('select n from settled'),
    ])
    await pglite.transaction(async (tx) => {
      await tx.query(`insert into events (kind) values ('signup')`)
      await tx.query(`update t set x = 'b' where id = 1`)
      await tx.query(`insert into audit (what) values ('app')`)
    })
    await settled()
    expect(reads.map((stale) => stale())).toEqual([1, 0, 1, 1, 1])
    await pglite.close()
  })
})

describe('a live read filtering a column of an extension string type', () => {
  it('goes stale on a write of a value citext calls equal', async () => {
    const pglite = await emptyPGlite({ extensions: { citext } })
    await pglite.exec('create extension citext; create table users (id int primary key, email citext)')
    livePostgresOf(pglite, {})
    const read = await watched(pglite, "select id from users where email = 'a@x'")
    await written(pglite, "insert into users values (1, 'A@x')")
    expect(read.stale()).toBe(1)
    await pglite.close()
  })

  it('goes stale on the first row an EXISTS finds for an outer row', async () => {
    const pglite = await emptyPGlite({ extensions: { citext } })
    await pglite.exec(`create extension citext;
      create table users (id int primary key, email citext); create table invites (id int primary key, email citext);
      insert into users values (1, 'a@x'), (2, 'b@x'); insert into invites values (1, 'a@x')`)
    livePostgresOf(pglite, {})
    const read = await watched(
      pglite,
      'select id from users u where exists (select 1 from invites i where i.email = u.email)',
    )
    expect(read.rows).toEqual([{ id: 1 }])
    await written(pglite, "insert into invites values (2, 'B@x')")
    expect(read.stale()).toBe(1)
    await pglite.close()
  })
})

describe('a live read joining through a nullable uuid column', () => {
  it('goes stale on the first partner of a row, beside a row whose uuid is NULL', async () => {
    const pglite = await emptyPGlite()
    await pglite.exec(`create table projects (id uuid primary key, name text);
      create table tasks (id int primary key, owner int, project_id uuid);
      insert into tasks values (1, 1, null), (2, 1, 'a0000000-0000-0000-0000-000000000000')`)
    livePostgresOf(pglite, {})
    const read = await watched(
      pglite,
      'select t.id, p.name from tasks t join projects p on p.id = t.project_id where t.owner = 1',
    )
    expect(read.rows).toEqual([])
    await written(pglite, "insert into projects values ('A0000000-0000-0000-0000-000000000000', 'one')")
    expect(read.stale()).toBe(1)
    await pglite.close()
  })
})

describe('a live read of a table without columns', () => {
  it('goes stale on each row written to it', async () => {
    const pglite = await emptyPGlite()
    await pglite.exec('create table empty ()')
    livePostgresOf(pglite, {})
    const read = await watched(pglite, 'select count(*)::int as n from empty')
    expect(read.rows).toEqual([{ n: 0 }])
    await written(pglite, 'insert into empty default values')
    expect(read.stale()).toBe(1)
    const after = await watched(pglite, 'select count(*)::int as n from empty')
    await written(pglite, 'delete from empty')
    expect(after.stale()).toBe(1)
    await pglite.close()
  })
})

describe('a live read filtering with an operator the matcher reads and one it does not', () => {
  it('stays quiet on writes to rows the operator it reads rules out', async () => {
    const pglite = await emptyPGlite()
    await pglite.exec('create table t (id int primary key, user_id int, data jsonb)')
    livePostgresOf(pglite, {})
    const { stale } = await liveRead(() =>
      pglite.query('select id from t where user_id = $1 and data ? $2', [1, 'key']),
    )
    await written(pglite, `insert into t values (2, 2, '{"key": 1}')`)
    expect(stale()).toBe(0)
    await written(pglite, `insert into t values (1, 1, '{"key": 1}')`)
    expect(stale()).toBe(1)
    await pglite.close()
  })
})

describe("a transaction writing a table the catalog can't name and changing more than 10,000 rows", () => {
  it('stales the reads of the tables it locked, not every read', async () => {
    const pglite = await emptyPGlite()
    await pglite.exec(`
      create table t (id int primary key, x int);
      insert into t select i, 0 from generate_series(1, 10001) i;
      create table other (id int primary key);
      create table audit (id serial primary key, what text);
      create function audit() returns void language plpgsql as $$
        begin execute 'insert into audit (what) values (''signup'')'; end $$;`)
    livePostgresOf(pglite, {})
    const texts = ['select what from audit', 'select id from other', 'select x from t where id = 1']
    const reads = await Promise.all(texts.map((text) => watched(pglite, text)))
    await pglite.transaction(async (tx) => {
      await tx.query('select audit()')
      for (let id = 1; id <= 10001; id += 5000)
        await tx.query('update t set x = 1 where id between $1 and $1 + 4999', [id])
    })
    await settled()
    expect(reads.map((read) => read.stale())).toEqual([1, 0, 1])
    await pglite.close()
  })
})

describe('an update on Postgres 17 of a table whose BEFORE UPDATE trigger changes its key', () => {
  it('stales the read of the row under its old key', async () => {
    const pglite = await emptyPGlite()
    await pglite.exec(`create table t (id int primary key, x int);
      insert into t values (1, 0);
      create function moved() returns trigger language plpgsql as 'begin new.id := new.id + 10; return new; end';
      create trigger moves before update on t for each row execute function moved();`)
    asPostgres17(pglite)
    livePostgresOf(pglite, {})
    const read = await watched(pglite, 'select x from t where id = 1')
    await written(pglite, 'update t set x = 1 where id = 1')
    expect((await pglite.query('select id from t')).rows).toEqual([{ id: 11 }])
    expect(read.stale()).toBe(1)
    await pglite.close()
  })
})

describe('an upsert on Postgres 17 into a partitioned table', () => {
  it('writes its row and stales the reads of it', async () => {
    const pglite = await emptyPGlite()
    await pglite.exec(`create table t (id int primary key, x int) partition by range (id);
      create table t1 partition of t for values from (0) to (10)`)
    asPostgres17(pglite)
    livePostgresOf(pglite, {})
    const read = await watched(pglite, 'select x from t')
    await written(pglite, 'insert into t values (1, 1) on conflict (id) do update set x = 2')
    expect((await pglite.query('select x from t')).rows).toEqual([{ x: 1 }])
    expect(read.stale()).toBe(1)
    await pglite.close()
  })
})

describe('an upsert into a table without a primary key', () => {
  it('stales a count of its rows when it inserts one', async () => {
    const pglite = await emptyPGlite()
    await pglite.exec('create table t (id int unique, x int)')
    livePostgresOf(pglite, {})
    const read = await watched(pglite, 'select count(*)::int as n from t')
    await written(pglite, 'insert into t values (1, 1) on conflict (id) do update set x = 2')
    expect(read.stale()).toBe(1)
    await pglite.close()
  })

  it('stales a read of the row it updates, whose every column was NULL', async () => {
    const pglite = await emptyPGlite()
    await pglite.exec('create table t (id int unique nulls not distinct, x int); insert into t default values')
    livePostgresOf(pglite, {})
    const read = await watched(pglite, 'select id from t where x is null')
    await written(pglite, 'insert into t values (null, 1) on conflict (id) do update set x = excluded.x')
    expect(read.stale()).toBe(1)
    await pglite.close()
  })
})

describe('a write with a table it calls `old`, as `RETURNING` calls the row before it', () => {
  it.each([
    ['the one an upsert writes', 'insert into t as old values (1) on conflict (id) do update set n = old.n + 1'],
    ['one an update joins', 'update t set n = old.k from (values (1)) as old(k) where t.id = old.k'],
  ])('%s', async (_, write) => {
    const pglite = await emptyPGlite()
    await pglite.exec('create table t (id int primary key, n int default 0); insert into t values (1, 0)')
    livePostgresOf(pglite, {})
    const read = await watched(pglite, 'select id from t where n = 0')
    await written(pglite, write)
    expect(read.stale()).toBe(1)
    await pglite.close()
  })
})

it("stales a join when the missing parent of a row is inserted, which a foreign key added later didn't check", async () => {
  const pglite = await emptyPGlite()
  await pglite.exec(`create table p (id int primary key); create table c (id int primary key, pid int);
    insert into c values (1, 5); alter table c add foreign key (pid) references p not valid`)
  livePostgresOf(pglite, {})
  const read = await watched(pglite, 'select c.id from c join p on p.id = c.pid')
  await written(pglite, 'insert into p values (5)')
  expect(read.stale()).toBe(1)
  await pglite.close()
})

it('watches a read of the schema tables for a schema change, not for a row', async () => {
  const pglite = await emptyPGlite()
  await pglite.exec('create table t (id int primary key)')
  livePostgresOf(pglite, {})
  const read = await watched(pglite, 'select c.relname from pg_catalog.pg_class c, information_schema.tables')
  await written(pglite, 'insert into t values (1)')
  expect(read.stale()).toBe(0)
  await written(pglite, 'create table u (id int)')
  expect(read.stale()).toBe(1)
  await pglite.close()
})

describe('a temporary table with the name of a table', () => {
  it('stales no read, and no write to it counts as one to that table', async () => {
    const pglite = await emptyPGlite()
    await pglite.exec('create table todos (id int primary key, done bool); insert into todos values (1, false)')
    livePostgresOf(pglite, {})
    const { stale } = await watched(pglite, 'select * from todos')
    const staging = [
      'begin',
      'create temp table todos (line text) on commit drop',
      "insert into todos values ('milk')",
      'commit',
    ]
    for (const text of staging) await pglite.query(text)
    await settled()
    expect(stale()).toBe(0)
    await written(pglite, 'update todos set done = true')
    expect(stale()).toBe(1)
    await pglite.close()
  })
})

describe('a live read of a materialized view', () => {
  it('goes stale once the view is refreshed, with the reads of the views over it alone', async () => {
    const pglite = await emptyPGlite()
    await pglite.exec(`create table todos (id int primary key, list int);
      create materialized view counts as select list, count(*) as n from todos group by list;
      create view busy as select list from counts where n > 0;`)
    livePostgresOf(pglite, {})
    const [counts, busy, todos] = [
      await watched(pglite, 'select * from counts'),
      await watched(pglite, 'select * from busy'),
      await watched(pglite, 'select * from todos where list = 2'),
    ]
    const signals = () => [counts, busy, todos].map(({ stale }) => stale())
    await written(pglite, 'insert into todos values (1, 1)')
    expect(signals()).toEqual([0, 0, 0])
    await written(pglite, 'refresh materialized view counts')
    expect(signals()).toEqual([1, 1, 0])
    await pglite.close()
  })
})

describe('a live read of a UNION', () => {
  it.each([
    ['of a CTE named like a table', 'with b as (select id from a) select id from b union all select id from b'],
    ['with a subquery in its LIMIT', 'select id from b union all select id from b limit (select count(*) from a)'],
  ])('%s goes stale on a write to the table that reads', async (_, text) => {
    const pglite = await emptyPGlite()
    await pglite.exec('create table a (id int primary key); create table b (id int primary key)')
    livePostgresOf(pglite, {})
    const read = await watched(pglite, text)
    await written(pglite, 'insert into a values (1)')
    expect(read.stale()).toBe(1)
    await pglite.close()
  })
})

describe('a live read of a function in its FROM', () => {
  it.each([
    [
      'of a column of a table before it',
      'select t.id, j from todos t, jsonb_array_elements_text(t.tags) j where t.user_id = 1',
      `update todos set tags = '["b"]' where id = 1`,
    ],
    [
      'of what a subquery reads',
      'select i from generate_series(1, (select count(*)::int from b)) i',
      'insert into b values (2)',
    ],
  ])('goes stale on a write to what its arguments read, %s', async (_, text, write) => {
    const pglite = await emptyPGlite()
    await pglite.exec(`create table todos (id int primary key, user_id int, tags jsonb);
      insert into todos values (1, 1, '["a"]');
      create table b (id int primary key); insert into b values (1)`)
    livePostgresOf(pglite, {})
    const read = await watched(pglite, text)
    await written(pglite, write)
    expect(read.stale()).toBe(1)
    await pglite.close()
  })
})

describe('a live read of a partitioned table or one of its partitions', () => {
  it.each([
    ['the partitioned table', 'a partition', 'select x from p where id = 5', 'insert into p1 values (5, 0)', 1],
    [
      'the partitioned table',
      'a partition, of another row',
      'select x from p where id = 150',
      'insert into p1 values (5, 0)',
      0,
    ],
    ['a partition', 'the partitioned table', 'select x from p1 where id = 1', 'update p set x = 1 where id = 1', 1],
    [
      'a partition',
      'the partitioned table, of a row of another partition',
      'select x from p1 where id = 1',
      'update p set x = 1 where id = 150',
      0,
    ],
    [
      'the row count of a partition',
      'the partitioned table, moving a row into it',
      'select count(*) from p1',
      'update p set id = 5 where id = 150',
      1,
    ],
    [
      'the row count of a partition',
      'the partitioned table, moving a row out of it',
      'select count(*) from p1',
      'update p set id = 160 where id = 1',
      1,
    ],
    [
      'the row count of a partition',
      'the partitioned table, of a row staying in it',
      'select count(*) from p1',
      'update p set x = 1 where id = 1',
      0,
    ],
    [
      'a table a trigger of a partition writes',
      'the partitioned table',
      'select n from audit',
      'insert into p values (5, 0)',
      1,
    ],
    [
      'a table a trigger of a partition writes',
      'the partitioned table, moving a row into the partition',
      'select n from audit',
      'update p set id = 5 where id = 150',
      1,
    ],
    [
      'a table a trigger of a partition writes',
      'the partitioned table, of a row staying in the partition',
      'select n from audit',
      'update p set x = 1 where id = 1',
      0,
    ],
  ])('of %s gets a write to %s', async (_, __, text, write, stale) => {
    const pglite = await emptyPGlite()
    await pglite.exec(`create table p (id int, x int) partition by range (id);
      create table p1 partition of p for values from (1) to (100);
      create table p2 partition of p for values from (100) to (200);
      insert into p values (1, 0), (150, 0);
      create table audit (n int); insert into audit values (0);
      create function audited() returns trigger language plpgsql as 'begin update audit set n = n + 1; return null; end';
      create trigger audits after insert on p1 for each row execute function audited();`)
    livePostgresOf(pglite, {})
    const read = await watched(pglite, text)
    await written(pglite, write)
    expect(read.stale()).toBe(stale)
    await pglite.close()
  })
})

describe('a live read of a table and a child table of it', () => {
  const SCHEMA = `create table p (id int primary key, v int);
    create table c (id int primary key, pid int, v int, w int);
    insert into p values (1, 2), (2, 3), (3, 4), (4, 1);
    insert into c values (10, 1, 1, 0), (11, 2, 2, 0);
    create function doubled(p) returns int language sql stable as 'select $1.v * 2'`

  it.each([
    [
      'the subquery whose value an IN tests',
      'select id from p where (select max(v) from c) in (select v from p) order by id',
      'update c set w = 1',
      'update c set v = 77',
    ],
    [
      'a subquery in the VALUES an IN lists',
      'select id from p where id in (values ((select max(pid) from c))) order by id',
      'update c set w = 1',
      'update c set pid = 4',
    ],
    [
      'the rows a NOT IN lists, whose NULL refuses every row',
      'select id from p where id = 3 and id not in (select pid from c)',
      'insert into c values (12, 2, 1, 0)',
      'insert into c values (13, null, 1, 0)',
    ],
    [
      'the rows a NOT IN lists, any of which refuses the NULL of a left join',
      'select p.id from p left join c on c.pid = p.id and c.v = 9 where c.v not in (select k.w from c k where k.w > 50) order by p.id',
      'update c set w = 1',
      'update c set w = 77 where id = 10',
    ],
    [
      'the side of a left join its WHERE tests, whose row leaves',
      'select p.id from p left join c on p.id = c.pid where c.id is null order by p.id',
      'update c set w = 1',
      'delete from c where id = 10',
    ],
    [
      'the side of a left join its WHERE tests, whose row enters',
      'select p.id from p left join c on p.id = c.pid where c.v = 1 order by p.id',
      'update c set w = 1',
      'insert into c values (12, 3, 1, 0)',
    ],
    [
      'the side of a left join its WHERE tests, whose row changes',
      'select p.id from p left join c on p.id = c.pid where c.v = 1 order by p.id',
      'update c set w = 1',
      'update c set v = 1 where id = 11',
    ],
    [
      'the side of a right join its WHERE tests',
      'select p.id from c right join p on p.id = c.pid where c.id is null order by p.id',
      'update c set w = 1',
      'delete from c where id = 10',
    ],
    [
      'the table through which a left join its WHERE tests attaches',
      'select p.id from p left join c on p.id = c.pid left join p q on q.id = c.v where q.id is null order by p.id',
      'update c set w = 1',
      'delete from c where id = 10',
    ],
    [
      'the table an inner join on the side of a right join needs',
      'select p.id from p q join c on q.id = c.v right join p on p.id = c.pid where q.id is null order by p.id',
      'update c set w = 1',
      'delete from c where id = 10',
    ],
    [
      'the side of a left join a page is ordered by',
      'select p.id from p left join c on p.id = c.pid order by c.v nulls first, p.id limit 1',
      'update c set w = 1',
      'delete from c where id = 10',
    ],
    [
      'the side of a left join, by the rows it attaches to',
      'select p.id, c.v from p left join c on p.id = c.pid order by p.id, c.id',
      'insert into c values (12, 99, 1, 0)',
      'insert into c values (13, 3, 1, 0)',
    ],
    [
      'the column a page is ordered by the position of, past a *',
      'select *, id as k from p order by 2 limit 1',
      'update c set w = 1',
      'insert into p values (5, 0)',
    ],
    [
      'the column a page is ordered by the position of, past a qualified *',
      'select p.*, id as k from p order by 2 limit 1',
      'update c set w = 1',
      'insert into p values (5, 0)',
    ],
    [
      'the column a page is ordered by the position of, by the rows it returned',
      'select id, v from p order by 2 limit 1',
      'insert into p values (6, 9)',
      'insert into p values (5, 0)',
    ],
    [
      'its rows, listing a column compared with IS DISTINCT FROM',
      'select id, id is distinct from 1 as other from p order by id',
      'update c set w = 1',
      'insert into p values (5, 0)',
    ],
    ['its rows, listing no column', 'select from p', 'update c set w = 1', 'insert into p values (5, 0)'],
    [
      'its rows, of a subquery listing no column',
      'select * from (select from p) as t',
      'update c set w = 1',
      'insert into p values (5, 0)',
    ],
    [
      'its rows, of a UNION listing no column',
      'select from p where v > 1 union all select from p',
      'update c set w = 1',
      'insert into p values (5, 0)',
    ],
    [
      'a table whose columns its FROM names anew',
      'select * from p as t (a, b) where a < 3 order by a',
      'update c set w = 1',
      'update p set v = 9 where id = 1',
    ],
    [
      'its rows, listing a column named as a hidden one',
      'select v as "__live_0" from p where id = 1',
      'update p set v = 5 where id = 2',
      'update p set v = 9 where id = 1',
    ],
    [
      'the side of a left join, by the rows it attaches to before a page',
      'select p.id from p left join c on p.id = c.pid order by p.id limit 4 offset 1',
      'update c set w = 1',
      'insert into c values (12, 1, 1, 0)',
    ],
    [
      'the side of a left join a page is ordered by the name of',
      'select p.id, c.v as k from p left join c on p.id = c.pid order by k nulls first, p.id limit 1',
      'update c set w = 1',
      'delete from c where id = 10',
    ],
    [
      'the side of a left join a page is ordered by the position of',
      'select p.id, c.v from p left join c on p.id = c.pid order by 2 nulls first, p.id limit 1',
      'update c set w = 1',
      'delete from c where id = 10',
    ],
    [
      'the subquery of a left join lateral its WHERE tests',
      'select p.id from p left join lateral (select id from c where c.pid = p.id limit 1) child on true where child.id is null order by p.id',
      'update c set w = 1',
      'delete from c where id = 10',
    ],
    [
      'the subquery a page is ordered by the name of',
      'select p.id, (select min(v) from c where c.pid = p.id) as k from p order by k nulls first, p.id limit 1',
      'update c set w = 1',
      'delete from c where id = 10',
    ],
    [
      'the subquery of a left join lateral before a page, whose ties it returns',
      'select p.id from p left join lateral (select c.id from c where c.pid = p.id order by v fetch first 1 row with ties) child on true order by p.id limit 4 offset 1',
      'update c set w = 1',
      'insert into c values (12, 1, 1, 0)',
    ],
    [
      'the subquery of a left join lateral before a page, whose aggregate a set-returning function expands',
      'select p.id from p left join lateral (select generate_series(1, count(*)) from c where c.pid = p.id) child on true order by p.id limit 4 offset 1',
      'update c set w = 1',
      'insert into c values (12, 1, 1, 0)',
    ],
    ...[
      ['a set-returning function lists the rows of', 'unnest(array(select id from c where c.pid = p.id))'],
      ['a set-returning function counts', 'generate_series(1, (select count(*) from c where c.pid = p.id))'],
    ].flatMap(([how, target]) => [
      [
        `the subquery ${how}, for its first row`,
        `select p.id, ${target} from p order by p.id`,
        'update c set w = 1',
        'insert into c values (12, 3, 1, 0)',
      ],
      [
        `the subquery ${how}, for its last row`,
        `select p.id, ${target} from p order by p.id`,
        'update c set w = 1',
        'delete from c where id = 10',
      ],
    ]),
    [
      'an EXISTS listing a set-returning function, for its first row',
      'select p.id from p where exists (select generate_series(1, 3) from c where c.pid = p.id) order by p.id',
      'update c set w = 1',
      'insert into c values (12, 3, 1, 0)',
    ],
    [
      'an EXISTS listing a set-returning function, for its last row',
      'select p.id from p where exists (select generate_series(1, 3) from c where c.pid = p.id) order by p.id',
      'update c set w = 1',
      'delete from c where id = 10',
    ],
    ...['generate_series(1, 3)', 'unnest(array[3, 4, 5])'].map((call) => [
      `an EXISTS ordered by a set-returning function (${call}), for its last row`,
      `select p.id from p where exists (select 1 from c where c.pid = p.id order by ${call}) order by p.id`,
      'update c set w = 1',
      'delete from c where id = 10',
    ]),
    [
      'an IN ordered by a set-returning function, for its last row',
      'select id from p where id in (select pid from c order by generate_series(1, 3)) order by id',
      'update c set w = 1',
      'delete from c where id = 10',
    ],
    ...['count(*)', '1 + count(*)'].map((target) => [
      `an EXISTS listing an aggregate (${target}), which returns a row for a parent without children`,
      `select id from p where exists (select ${target} from c where c.pid = p.id) order by id`,
      'update c set w = 1',
      'insert into p values (5, 0)',
    ]),
    [
      'the subquery a page is ordered by the name Postgres gives it',
      'select p.id, (select min(v) from c where c.pid = p.id) from p order by min nulls first, p.id limit 1',
      'update c set w = 1',
      'delete from c where id = 10',
    ],
    [
      'the subquery a page is ordered by the name Postgres gives it, which a column of its table has',
      'select p.id, (select v from c where c.pid = p.id limit 1) from p order by v nulls first, p.id limit 1',
      'update c set w = 1',
      'delete from c where id = 10',
    ],
    [
      'the columns a natural join compares',
      'select p.id from p natural join c',
      'update c set w = 1',
      'update c set id = 1, v = 2 where id = 10',
    ],
    [
      'the side of a natural left join its WHERE tests',
      'select p.id from p natural left join c where c.pid is null order by p.id',
      'update c set w = 1',
      'update c set id = 1, v = 2 where id = 10',
    ],
    [
      'the tables of a join named as a whole',
      'select * from (p join c on p.id = c.pid) as j',
      'update c set w = 1 where id = 99',
      'update c set w = 1',
    ],
    [
      'the column a join with a subquery compares by USING',
      'select p.id from p join (select distinct v from c) s using (v) order by p.id',
      'update c set w = 1',
      'update p set v = 2 where id = 2',
    ],
    [
      'the row a function computes a field of',
      'select p.id, p.doubled from p order by p.id',
      'update c set w = 1',
      'update p set v = 9 where id = 1',
    ],
    [
      'a row whose unlisted primary key changed before',
      'select w from c order by pid',
      'update c set id = 99 where id = 10',
      'update c set w = 5 where id = 99',
    ],
    ['its groups, listing no column', 'select from p group by id', 'update c set w = 1', 'insert into p values (5, 0)'],
    [
      'the version of its row',
      'select xmin from p where id = 1',
      'update p set v = 5 where id = 2',
      'update p set v = 2 where id = 1',
    ],
    [
      'the place of its row',
      'select t.ctid from p t where id = 1',
      'update p set v = 5 where id = 2',
      'update p set v = 2 where id = 1',
    ],
  ])('reads the rows an ordinary read does, and watches %s', async (_, text, quiet, write) => {
    const pglite = await emptyPGlite()
    await pglite.exec(SCHEMA)
    const unwrapped = (await pglite.query(text)).rows
    livePostgresOf(pglite, {})
    const read = await watched(pglite, text)
    const before = (await pglite.query(text)).rows
    expect(before).toEqual(unwrapped)
    expect(read.rows).toEqual(before)
    await written(pglite, quiet)
    expect(read.stale()).toBe(0)
    await written(pglite, write)
    expect((await pglite.query(text)).rows).not.toEqual(before)
    expect(read.stale()).toBe(1)
    await pglite.close()
  })

  it('hears of the last row of a long write, and not of a write before it started', async () => {
    const pglite = await emptyPGlite()
    await pglite.exec(SCHEMA)
    livePostgresOf(pglite, {})
    const before = await watched(pglite, 'select * from p where v + 0 > 4')
    // Each row takes longer than a write may block the server for.
    let now = performance.now()
    const clock = vi.spyOn(performance, 'now').mockImplementation(() => (now += 25))
    await pglite.query('update p set v = v + 1')
    const after = await watched(pglite, 'select * from p where v + 0 > 3')
    clock.mockRestore()
    await vi.waitUntil(() => performance.now() > now)
    await settled()
    expect([before.stale(), after.stale()]).toEqual([1, 0])
    await pglite.close()
  })

  it('returns the column a write returns named as a hidden one', async () => {
    const pglite = await emptyPGlite()
    await pglite.exec(SCHEMA)
    livePostgresOf(pglite, {})
    const read = await watched(pglite, 'select * from p where id = 1')
    const { rows } = await pglite.query('update p set v = 7 where id = 1 returning v as "__live_0"')
    expect(rows).toEqual([{ __live_0: 7 }])
    await written(pglite, 'select 1')
    expect(read.stale()).toBe(1)
    await pglite.close()
  })

  it('writes a table once a column of it was dropped outside the app, and stales the reads of its rows only', async () => {
    const pglite = await emptyPGlite()
    const outside = pglite.query.bind(pglite)
    await outside('create table t (id int primary key, x int, legacy int)')
    livePostgresOf(pglite, {})
    await pglite.query('insert into t values (1, 0), (2, 0)')
    const reads = await Promise.all([1, 2].map((id) => watched(pglite, `select x from t where id = ${id}`)))
    await outside('alter table t drop column legacy')
    await written(pglite, 'update t set x = 1 where id = 1')
    expect(reads.map((read) => read.stale())).toEqual([1, 0])
    await pglite.close()
  })

  it('changes a column of a row with a wide document without sending the document back, whose reads stay fresh', async () => {
    const pglite = await emptyPGlite()
    // Random, so that Postgres can't compress it.
    await pglite.exec(`create table t (id int primary key, flag boolean, doc text);
      insert into t select 1, false, string_agg(md5(random()::text), '') from generate_series(1, 1000)`)
    const query = pglite.query.bind(pglite)
    let answer = 0
    pglite.query = (async (text: string, ...rest: []) => {
      const result = await query(text, ...rest)
      if (text.startsWith('update')) answer = JSON.stringify(result.rows).length
      return result
    }) as typeof query
    livePostgresOf(pglite, {})
    const reads = await Promise.all(['doc', 'flag'].map((c) => watched(pglite, `select ${c} from t where id = 1`)))
    await written(pglite, 'update t set flag = true where id = 1')
    expect(reads.map((read) => read.stale())).toEqual([0, 1])
    expect(answer).toBeLessThan(200)
    await written(pglite, "update t set doc = doc || 'x' where id = 1")
    expect(reads.map((read) => read.stale())).toEqual([1, 1])
    await pglite.close()
  })

  it('reads and writes a table as it is again once ROLLBACK TO undid a change of its columns', async () => {
    const pglite = await emptyPGlite()
    await pglite.exec(SCHEMA)
    livePostgresOf(pglite, {})
    const undone = ['begin', 'savepoint s', 'alter table p add column x int', 'select * from p']
    for (const text of [...undone, 'rollback to s', 'release s', 'commit']) await pglite.query(text)
    const read = await watched(pglite, 'select * from p where id = 1')
    expect(read.rows).toEqual([{ id: 1, v: 2 }])
    await written(pglite, 'update p set v = 9 where id = 1')
    expect(read.stale()).toBe(1)
    await pglite.close()
  })

  it('watches the side of a Drizzle left join its where() tests', async () => {
    const pglite = await emptyPGlite()
    await pglite.exec(SCHEMA)
    const p = pgTable('p', { id: integer('id').primaryKey(), v: integer('v') })
    const c = pgTable('c', { id: integer('id').primaryKey(), pid: integer('pid'), v: integer('v') })
    const db = liveDrizzle(drizzle(pglite))
    const read = () => db.select({ id: p.id }).from(p).leftJoin(c, eq(p.id, c.pid)).where(isNull(c.id)).orderBy(p.id)
    const { sent, stale } = await sendLive(() => read().live())
    expect(sent).toEqual(await read())
    await written(pglite, 'delete from c where id = 10')
    expect(await read()).toEqual([{ id: 1 }, { id: 3 }, { id: 4 }])
    expect(stale()).toBe(1)
    await pglite.close()
  })
})

describe('a live read of SELECT DISTINCT', () => {
  it.each([
    // `1.0` and `1.00` are one value, of two texts.
    [
      'a numeric column',
      'select distinct x from n order by x',
      'update n set v = 9 where id = 1',
      'insert into n values (5, 3)',
    ],
    [
      'an integer column, by the values it returned',
      'select distinct v from n order by v',
      'insert into n values (4, 1, 7)',
      'insert into n values (5, 0, 9)',
    ],
  ])('of %s reads the rows an ordinary read does, and goes stale on a new value', async (_, text, quiet, write) => {
    const pglite = await emptyPGlite()
    await pglite.exec(`create table n (id int primary key, x numeric, v int);
      insert into n values (1, 1.0, 7), (2, 1.00, 7), (3, 2.0, 8);`)
    livePostgresOf(pglite, {})
    const read = await watched(pglite, text)
    const before = (await pglite.query(text)).rows
    expect(read.rows).toEqual(before)
    await written(pglite, quiet)
    expect(read.stale()).toBe(0)
    await written(pglite, write)
    expect((await pglite.query(text)).rows).not.toEqual(before)
    expect(read.stale()).toBe(1)
    await pglite.close()
  })
})
