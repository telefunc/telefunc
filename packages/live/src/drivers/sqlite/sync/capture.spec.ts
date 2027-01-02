// node:sqlite through the capture every synchronous SQLite driver shares (better-sqlite3 and bun:sqlite too): a live
// read goes stale when a committed write changes what it read, and only then.

import assert from 'node:assert'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import Database from 'better-sqlite3'
import { eq } from 'drizzle-orm'
import { drizzle } from 'drizzle-orm/better-sqlite3'
import { integer, sqliteTable, text } from 'drizzle-orm/sqlite-core'
import type { BroadcastTransport } from 'telefunc'
import { afterAll, describe, expect, it } from 'vitest'
import { liveDrizzle } from '@telefunc/live/drizzle/sqlite'
import { liveRead, sendLive, settled } from '../../../test/liveRead.js'
import { liveDatabaseOfFile } from '../nodeSqlite.js'

/** The texts node:sqlite prepared, and those it refused, ours among them: the capture prepares through
 *  `DatabaseSync.prototype`, as it was before the first file was wrapped. */
const prepared: string[] = []
const refused: string[] = []
const { prepare } = DatabaseSync.prototype
DatabaseSync.prototype.prepare = function (this: DatabaseSync, text: string, ...options: unknown[]) {
  prepared.push(text)
  try {
    return (prepare as (text: string, ...options: unknown[]) => ReturnType<typeof prepare>).call(this, text, ...options)
  } catch (err) {
    refused.push(text)
    throw err
  }
} as typeof prepare

/** The start of a text node:sqlite refuses to run once, as an older SQLite refuses some: the capture runs its own
 *  through `DatabaseSync.prototype.exec` too. */
let refusedOnce: string | undefined
const REFUSAL = new Error('refused')
const { exec } = DatabaseSync.prototype
DatabaseSync.prototype.exec = function (this: DatabaseSync, text: string) {
  if (refusedOnce && text.startsWith(refusedOnce)) {
    refusedOnce = undefined
    throw REFUSAL
  }
  return exec.call(this, text)
}

const folder = mkdtempSync(join(tmpdir(), 'live-sqlite-'))
/** The connections the tests opened: closed before their files are removed. */
const connections: DatabaseSync[] = []
afterAll(() => {
  for (const db of connections) db.close()
  rmSync(folder, { recursive: true, force: true })
})

let files = 0
/** A connection on a new file, which `setup` creates; wrapped before it, unless `wrap` is `'later'`. */
function open(setup: string, wrap: 'now' | 'later' = 'now'): { db: DatabaseSync; path: string } {
  const path = join(folder, `${++files}.sqlite`)
  if (wrap === 'now') liveDatabaseOfFile(path, {})
  const db = connect(path)
  db.exec(setup)
  return { db, path }
}

function connect(path: string): DatabaseSync {
  const db = new DatabaseSync(path)
  // A test can wait seconds for a busy disk
  exec.call(db, 'pragma synchronous = off')
  connections.push(db)
  return db
}

/** Reads `text` live, as a telefunction does, and counts the stale signals its result gets. */
async function watch(db: DatabaseSync, text: string, ...params: string[]): Promise<() => Promise<number>> {
  const { stale } = await liveRead(async () => db.prepare(text).all(...params))
  return async () => {
    await settled()
    return stale()
  }
}

/** Ends `rows` early, as a `break` out of a `for … of` does. */
function ended(rows: Iterator<unknown>): IteratorResult<unknown> {
  assert(rows.return)
  return rows.return()
}

const TWO_ROWS = "create table t (id integer primary key, x text unique); insert into t values (1, 'a'), (2, 'b')"

describe('SQLite capture', () => {
  it('announces what a text kept before its statement that failed', async () => {
    const { db } = open(TWO_ROWS)
    const stale = await watch(db, 'select * from t')
    expect(() => db.exec("update t set x = 'c' where id = 1; insert into t values (2, 'd')")).toThrow()
    expect(await stale()).toBe(1)
  })

  it('announces the rows an OR FAIL statement changed before its conflict', async () => {
    const { db } = open(TWO_ROWS)
    const stale = await watch(db, 'select * from t')
    expect(() => db.prepare("update or fail t set x = 'c'").run()).toThrow()
    expect(db.prepare('select x from t where id = 1').get()).toEqual({ x: 'c' })
    expect(await stale()).toBe(1)
  })

  it('announces the row a REPLACE in a text deleted', async () => {
    const { db } = open("create table t (id integer primary key, x text unique); insert into t values (1, 'a')")
    const stale = await watch(db, 'select * from t where id = 1')
    db.exec("replace into t (x) values ('a'); select 1")
    expect(db.prepare('select * from t where id = 1').all()).toEqual([])
    expect(await stale()).toBe(1)
  })

  it('announces the writes of an INSERT, an UPDATE and a DELETE after a WITH clause', async () => {
    const { db } = open(TWO_ROWS)
    for (const write of [
      "with c (id, x) as (select 3, 'c') insert into t select * from c",
      "with c (id) as (select 3) update t set x = 'd' where id in (select id from c)",
      'with c (id) as (select 3) delete from t where id in (select id from c)',
    ]) {
      const stale = await watch(db, 'select * from t where id = 3')
      db.prepare(write).run()
      expect(await stale()).toBe(1)
    }
  })

  it("announces the row a trigger's REPLACE deleted, and no row of the table it fired on that the write missed", async () => {
    const { db } = open(`create table t (id integer primary key, x text unique); insert into t values (1, 'old');
      create table incoming (x text);
      create trigger inbox after insert on incoming begin insert or replace into t (x) values (new.x); end`)
    const replaced = await watch(db, 'select * from t where id = 1')
    const missed = await watch(db, "select * from incoming where x = 'other'")
    db.prepare("insert into incoming values ('old')").run()
    expect(db.prepare('select * from t where id = 1').all()).toEqual([])
    expect([await replaced(), await missed()]).toEqual([1, 0])
  })

  it('announces a write row by row after a temp_store setting deleted the change log, and after reading it', async () => {
    for (const pragma of ['PRAGMA temp_store = MEMORY', 'PRAGMA main.temp_store(FILE)', 'PRAGMA temp_store']) {
      const { db } = open(TWO_ROWS)
      const one = await watch(db, 'select * from t where id = 1')
      const two = await watch(db, 'select * from t where id = 2')
      db.exec(pragma)
      db.prepare("update t set x = 'c' where id = 1").run()
      expect([await one(), await two()]).toEqual([1, 0])
    }
  })

  it('compares a number column with text as SQLite converts it, and text that is no number as unknown', async () => {
    const { db } = open('create table m (amount real); create table t (id integer primary key)')
    const third = await watch(db, 'select * from m where amount = ?', '0.3333333333333333')
    const rounded = await watch(db, 'select * from m where amount = ?', '123.4500000000000001')
    const otherAmount = await watch(db, 'select * from m where amount = ?', '19.99')
    db.prepare('insert into m values (?)').run(1 / 3)
    db.prepare('insert into m values (?)').run(123.45)
    expect(db.prepare('select count(*) as n from m where amount = ?').get('123.4500000000000001')).toEqual({ n: 1 })
    expect([await third(), await rounded(), await otherAmount()]).toEqual([1, 1, 0])
    const empty = await watch(db, 'select * from t where id <> ?', '')
    const otherId = await watch(db, 'select * from t where id = ?', '2')
    db.prepare('insert into t values (0)').run()
    expect([await empty(), await otherId()]).toEqual([1, 0])
    const hex = await watch(db, 'select * from t where id <> ?', '0x1')
    db.prepare('insert into t values (1)').run()
    expect(db.prepare('select id from t where id <> ?').all('0x1')).toEqual([{ id: 0 }, { id: 1 }])
    expect([await hex(), await otherId()]).toEqual([1, 0])
  })

  it('compares an INTEGER past 2^53 with a REAL as SQLite does', async () => {
    const { db } = open('create table t (id integer primary key, x text)')
    const below = await watch(db, 'select x from t where id < ?', '9223372036854775808')
    const other = await watch(db, 'select x from t where id = ?', '9223372036854775806')
    db.exec("insert into t values (9223372036854775807, 'a')")
    expect(db.prepare('select x from t where id < ?').all('9223372036854775808')).toEqual([{ x: 'a' }])
    expect([await below(), await other()]).toEqual([1, 0])
  })

  it.each([
    'select count(*) filter (where done) from todos where owner = 1',
    'with mine (id, note) as (select id, note from todos where owner = 1) select note from mine',
    'with mine as materialized (select * from todos where owner = 1) select note from mine',
    'select * from todos where owner is 1',
    'select * from todos indexed by owners where owner = 1',
    "select * from todos where owner = 1 and note not glob 'b*'",
    'select note, sum(id) over (order by id rows 1 preceding exclude current row) from todos where owner = 1',
    'select * from todos where done and owner = 1',
    'select * from todos where done is true and owner = 1',
    'select * from todos where (owner, id) in (values (1, 1), (2, 1))',
    'select * from todos where (owner, id) not in ((2, 2), (1, 3))',
    'select * from todos where owner in (values (1), (3))',
    'select * from todos where (owner, id) < (2, 2) order by owner, id limit 5',
  ])('stales on a change to a row it reads, and on no other: %s', async (text) => {
    const { db } = open(`create table todos (id integer primary key, owner int, note text, done int);
      create index owners on todos (owner);
      insert into todos values (1, 1, 'a', 1), (2, 2, 'a', 1)`)
    const stale = await watch(db, text)
    db.exec("update todos set note = 'b', done = 0 where id = 2")
    expect(await stale()).toBe(0)
    db.exec("update todos set note = 'b', done = 0 where id = 1")
    expect(await stale()).toBe(1)
  })

  it("watches the tables a read names when the parser can't read it", async () => {
    const { db } = open('create table a (id integer primary key); create table b (id int); create table c (id int)')
    const stale = await watch(db, 'with x as (select id << 1 as id from a) select * from x join b on b.id = x.id')
    db.exec('insert into c values (1)')
    expect(await stale()).toBe(0)
    db.exec('insert into b values (1)')
    expect(await stale()).toBe(1)
  })

  it('matches LIKE with case on a connection whose case_sensitive_like is on, and ignoring case otherwise', async () => {
    const insensitive = open('create table t (x text)')
    const sensitive = open('pragma case_sensitive_like = on; create table t (x text)', 'later')
    liveDatabaseOfFile(sensitive.path, {})
    const text = "select * from t where x not like 'A%'"
    const [onSensitive, onInsensitive] = [await watch(sensitive.db, text), await watch(insensitive.db, text)]
    sensitive.db.prepare("insert into t values ('apple')").run()
    insensitive.db.prepare("insert into t values ('apple')").run()
    expect([sensitive.db.prepare(text).all(), insensitive.db.prepare(text).all()]).toEqual([[{ x: 'apple' }], []])
    expect([await onSensitive(), await onInsensitive()]).toEqual([1, 0])
  })

  it.each([
    { order: 'A then B, which turned it on once wrapped', wrap: 'before', told: { a: 0, b: 1 } },
    { order: 'A then B, which turned it on before wrapping', wrap: 'after', told: { a: 0, b: 1 } },
    { order: 'B then A', wrap: 'before', told: { b: 1, a: 0 } },
    { order: 'B alone', wrap: 'before', told: { b: 1 } },
  ] as const)("matches LIKE on one file by each connection's case_sensitive_like: $order", async ({ wrap, told }) => {
    const a = open('create table t (x text)', 'later')
    if (wrap === 'before') liveDatabaseOfFile(a.path, {})
    const b = connect(a.path)
    b.exec('pragma case_sensitive_like = on')
    if (wrap === 'after') liveDatabaseOfFile(a.path, {})
    const text = "select * from t where x not like 'A%'"
    const stale = new Map<string, () => Promise<number>>()
    for (const read of Object.keys(told)) stale.set(read, await watch(read === 'a' ? a.db : b, text))
    a.db.prepare("insert into t values ('apple')").run()
    expect([a.db.prepare(text).all(), b.prepare(text).all()]).toEqual([[], [{ x: 'apple' }]])
    const counted: Record<string, number> = {}
    for (const [read, signals] of stale) counted[read] = await signals()
    expect(counted).toEqual(told)
  })

  it('asks for the value of an operand once for the connections of one file', async () => {
    const a = open('create table t (id integer primary key)')
    const b = connect(a.path)
    const text = 'select * from t where id = ?'
    prepared.length = 0
    const [first, second] = [await watch(a.db, text, '1'), await watch(b, text, '1')]
    expect(prepared.filter((query) => query.startsWith('SELECT CASE WHEN'))).toHaveLength(1)
    a.db.prepare('insert into t values (1)').run()
    expect([await first(), await second()]).toEqual([1, 1])
  })

  it('announces a savepoint outside a transaction once released, and nothing it rolled back', async () => {
    const { db } = open(TWO_ROWS)
    const stale = await watch(db, 'select * from t')
    db.exec('savepoint app')
    db.prepare("update t set x = 'c' where id = 1").run()
    expect(await stale()).toBe(0)
    db.exec('rollback to app')
    db.exec('release app')
    expect(await stale()).toBe(0)
    db.exec('savepoint app')
    db.prepare("update t set x = 'c' where id = 1").run()
    db.exec('release app')
    expect(await stale()).toBe(1)
  })

  it('announces nothing of a transaction SQLite rolled back by itself, and the writes after it', async () => {
    const { db } = open(TWO_ROWS)
    const second = await watch(db, 'select * from t where id = 2')
    const all = await watch(db, 'select * from t')
    db.exec('begin')
    db.prepare("update t set x = 'c' where id = 2").run()
    expect(() => db.prepare("insert or rollback into t values (1, 'duplicate')").run()).toThrow()
    expect(db.isTransaction).toBe(false)
    db.prepare("update t set x = 'd' where id = 1").run()
    expect([await second(), await all()]).toEqual([0, 1])
  })

  it('announces a transaction committed after its first COMMIT failed', async () => {
    const { db } = open(`pragma foreign_keys = on; create table p (id integer primary key);
      create table c (id integer primary key, p int references p (id) deferrable initially deferred)`)
    const stale = await watch(db, 'select * from c')
    db.exec('begin')
    db.prepare('insert into c values (1, 5)').run()
    expect(() => db.exec('commit')).toThrow()
    expect(db.isTransaction).toBe(true)
    db.prepare('insert into p values (5)').run()
    db.exec('commit')
    expect(await stale()).toBe(1)
  })

  it('stales a join when the parent of a row written with foreign keys off is inserted', async () => {
    const { db } = open(`pragma foreign_keys = off; create table p (id integer primary key);
      create table c (id integer primary key, p int references p); insert into c values (1, 5);
      pragma foreign_keys = on`)
    const stale = await watch(db, 'select c.id from c join p on p.id = c.p')
    db.prepare('insert into p values (5)').run()
    expect(await stale()).toBe(1)
  })

  it("follows the transaction state SQLite tells after a text the parser can't read", async () => {
    const { db } = open(TWO_ROWS)
    db.exec('begin; reindex')
    const rolledBack = await watch(db, 'select * from t')
    db.prepare("update t set x = 'c' where id = 1").run()
    db.exec('rollback')
    expect(await rolledBack()).toBe(0)
    db.exec('begin')
    db.exec('commit; reindex')
    const committed = await watch(db, 'select * from t')
    db.prepare("update t set x = 'c' where id = 1").run()
    expect(await committed()).toBe(1)
  })

  it("leaves changes() to the app's statements", () => {
    const { db } = open(
      `${TWO_ROWS}; create table audit (id integer);
      create trigger audited after insert on t begin insert into audit values (1); insert into audit values (2); end`,
    )
    db.prepare("insert into t values (3, 'c')").run()
    expect(db.prepare('select changes() as changes').get()).toEqual({ changes: 1 })
    db.prepare("update t set x = 'd' where id = 3 and changes() = 1").run()
    expect(db.prepare('select x from t where id = 3').get()).toEqual({ x: 'd' })
  })

  it('announces a write of up to 1,000 rows row by row, and a larger one as changing its tables', async () => {
    const { db } = open(`create table t (id integer primary key, x int);
      with recursive n (i) as (select 1 union all select i + 1 from n where i < 1002) insert into t select i, 0 from n`)
    const last = await watch(db, 'select * from t where id = 1002')
    db.prepare('update t set x = 1 where id <= 1000').run()
    expect(await last()).toBe(0)
    db.prepare('update t set x = 2 where id <= 1001').run()
    expect(await last()).toBe(1)
  })

  it('announces a write whose first rows the change log no longer holds', async () => {
    // Each row also changes four rows of a temporary table, which isn't logged: the log keeps the last of its rows only.
    const { db } = open(`create table t (id integer primary key, x int); create temp table scratch (x int);
      create temp trigger copied after update on t begin insert into scratch values (1), (2), (3), (4); end;
      with recursive n (i) as (select 1 union all select i + 1 from n where i < 900) insert into t select i, 0 from n`)
    const first = await watch(db, 'select * from t where id = 1')
    db.prepare('update t set x = 1').run()
    expect(await first()).toBe(1)
  })

  it('announces a write row by row in a table of 2,000 columns, the most SQLite allows', async () => {
    const columns = Array.from({ length: 1_999 }, (_, i) => `c${i} int`)
    const { db } = open(
      `create table t (id integer primary key, ${columns.join(', ')}); insert into t (id) values (1), (2)`,
    )
    const [first, second] = [
      await watch(db, 'select c1998 from t where id = 1'),
      await watch(db, 'select c1998 from t where id = 2'),
    ]
    db.prepare('update t set c1998 = 5 where id = 1').run()
    expect([await first(), await second()]).toEqual([1, 0])
  })

  it('announces nothing a ROLLBACK TO undid, and the writes after it', async () => {
    const { db } = open(TWO_ROWS)
    const first = await watch(db, 'select * from t where id = 1')
    const second = await watch(db, 'select * from t where id = 2')
    db.exec('begin; savepoint s')
    db.prepare("update t set x = 'c' where id = 1").run()
    db.exec('rollback to s')
    db.prepare("update t set x = 'd' where id = 2").run()
    db.exec('commit')
    expect([await first(), await second()]).toEqual([0, 1])
  })

  it('announces nothing a ROLLBACK TO undid after 10,001 updates, and the write before its savepoint', async () => {
    const { db } = open(TWO_ROWS)
    const first = await watch(db, 'select * from t where id = 1')
    const second = await watch(db, 'select * from t where id = 2')
    db.exec('begin')
    db.prepare("update t set x = 'c' where id = 2").run()
    db.exec('savepoint s')
    const update = db.prepare('update t set x = ? where id = 1')
    for (let i = 0; i < 10_001; i++) update.run(`${i}`)
    db.exec('rollback to s; release s; commit')
    expect(db.prepare('select x from t where id = 1').get()).toEqual({ x: 'a' })
    expect([await first(), await second()]).toEqual([0, 1])
  })

  it('announces the 10,001 updates of a savepoint its transaction kept', async () => {
    const { db } = open(TWO_ROWS)
    const stale = await watch(db, 'select * from t where id = 1')
    db.exec('begin; savepoint s')
    const update = db.prepare('update t set x = ? where id = 1')
    for (let i = 0; i < 10_001; i++) update.run(`${i}`)
    db.exec('release s; commit')
    expect(await stale()).toBe(1)
  })

  it("announces a write after a ROLLBACK TO the parser can't read", async () => {
    const { db } = open(TWO_ROWS)
    const first = await watch(db, 'select * from t where id = 1')
    const second = await watch(db, 'select * from t where id = 2')
    db.exec('begin; savepoint s')
    db.prepare("update t set x = 'c' where id = 1").run()
    // Read as a write of any table, until the next ROLLBACK TO undoes it too.
    db.exec('rollback to s; select 1 from t not indexed')
    db.exec('rollback to s')
    db.prepare("update t set x = 'd' where id = 2").run()
    db.exec('commit')
    expect([await first(), await second()]).toEqual([0, 1])
  })

  it("runs an iterator's statement as its rows are read, and closes it", () => {
    const { db } = open(TWO_ROWS)
    let evaluated = 0
    db.function('observed', (id) => {
      evaluated++
      return id
    })
    const rows = db.prepare('select observed(id) as id from t').iterate()
    expect(evaluated).toBe(0)
    expect(rows.next()).toEqual({ done: false, value: { id: 1 } })
    expect(evaluated).toBe(1)
    expect(ended(rows).done).toBe(true)
    expect(evaluated).toBe(1)
  })

  // The page's last row, a hidden column, tells that row 2 sorts after it.
  it('reads a live query through an iterator row by row, without its hidden columns', async () => {
    const { db } = open(TWO_ROWS)
    const { sent, stale } = await liveRead(async () => [...db.prepare('select * from t order by id limit 1').iterate()])
    expect(sent).toEqual([{ id: 1, x: 'a' }])
    db.prepare("update t set x = 'c' where id = 2").run()
    await settled()
    expect(stale()).toBe(0)
    db.prepare("update t set x = 'd' where id = 1").run()
    await settled()
    expect(stale()).toBe(1)
  })

  it.each(['read to its end', 'closed'])(
    'announces a write whose iterator was %s, and the write run while it was open, once the other connection sees them',
    async (end) => {
      const { db, path } = open(TWO_ROWS)
      const other = connect(path)
      const seen = () => other.prepare('select x from t order by id').all()
      const first = await watch(other, 'select * from t where id = 1')
      const second = await watch(other, 'select * from t where id = 2')
      const rows = db.prepare("update t set x = 'c' where id = 1 returning id").iterate()
      expect(rows.next()).toEqual({ done: false, value: { id: 1 } })
      // Another write while the iterator is open: SQLite commits both once it ended.
      db.prepare("update t set x = 'd' where id = 2").run()
      expect(seen()).toEqual([{ x: 'a' }, { x: 'b' }])
      expect([await first(), await second()]).toEqual([0, 0])
      // A client reading row 1 from the other connection meanwhile.
      const during = await watch(other, 'select x from t where id = 1')
      if (end === 'closed') ended(rows)
      else expect(rows.next().done).toBe(true)
      expect(seen()).toEqual([{ x: 'c' }, { x: 'd' }])
      expect([await first(), await second(), await during()]).toEqual([1, 1, 1])
    },
  )

  it('fails a COMMIT while a write read through an iterator is open, as SQLite does, and announces nothing rolled back', async () => {
    const { db, path } = open('create table p (id integer primary key, v int); insert into p values (1, 2), (2, 3)')
    const other = connect(path)
    const sum = () => other.prepare('select sum(v) as v from p').get()
    const stale = await watch(other, 'select sum(v) as v from p')
    db.exec('begin')
    const rows = db.prepare('update p set v = v + 10 returning id').iterate()
    expect(rows.next()).toEqual({ done: false, value: { id: 1 } })
    // SQLITE_BUSY
    expect(() => db.exec('commit')).toThrow(expect.objectContaining({ code: 'ERR_SQLITE_ERROR', errcode: 5 }))
    ended(rows)
    db.exec('rollback')
    expect(sum()).toEqual({ v: 5 })
    expect(await stale()).toBe(0)
  })

  it('runs nothing of a write whose iterator was closed before its first row, and the write once it was read', async () => {
    const { db, path } = open('create table p (id integer primary key, v int); insert into p values (1, 2), (2, 3)')
    const other = connect(path)
    const sum = () => other.prepare('select sum(v) as v from p').get()
    const stale = await watch(other, 'select sum(v) as v from p')
    const write = 'update p set v = v + 10 returning id'
    const closed = db.prepare(write).iterate()
    expect(sum()).toEqual({ v: 5 })
    expect(ended(closed).done).toBe(true)
    expect(sum()).toEqual({ v: 5 })
    expect(await stale()).toBe(0)
    const read = db.prepare(write).iterate()
    expect(read.next()).toEqual({ done: false, value: { id: 1 } })
    expect(ended(read).done).toBe(true)
    expect(sum()).toEqual({ v: 25 })
    expect(await stale()).toBe(1)
  })

  it.each([
    ["begin; update t set x = 'c' where id = 2; savepoint s", 'rollback to s; release s; commit'],
    ["update t set x = 'c' where id = 2; begin", 'rollback'],
  ])('announces a write in a text with transaction statements: %s, then %s', async (text, end) => {
    const { db } = open(TWO_ROWS)
    const stale = await watch(db, 'select * from t where id = 2')
    db.exec(text)
    db.exec(end)
    expect(db.prepare('select x from t where id = 2').get()).toEqual({ x: 'c' })
    expect(await stale()).toBe(1)
  })

  it('runs a text with transaction statements up to its first failing statement, as node:sqlite does', () => {
    const text =
      "begin; update t set x = 'c' where id = 1; insert into t values (2, 'z'); update t set x = 'd' where id = 2"
    const [captured, native] = [open(TWO_ROWS), open(TWO_ROWS, 'later')].map(({ db }) => {
      let error: unknown
      try {
        db.exec(text)
      } catch (err) {
        error = (err as Error).message
      }
      return { error, transaction: db.isTransaction, rows: db.prepare('select * from t order by id').all() }
    })
    expect(captured).toEqual(native)
    expect(captured).toEqual({
      error: 'UNIQUE constraint failed: t.id',
      transaction: true,
      rows: [
        { id: 1, x: 'c' },
        { id: 2, x: 'b' },
      ],
    })
  })

  it('announces a write to a grouped read with HAVING only when its group may cross the bound', async () => {
    const { db } = open(
      'create table t (id integer primary key, g integer); insert into t (g) values (1), (1), (2), (2), (2), (2), (2)',
    )
    const stale = await watch(db, 'select g, count(*) as n from t group by g having count(*) > 3')
    db.prepare('insert into t (g) values (1)').run()
    expect(await stale()).toBe(0)
    db.prepare('insert into t (g) values (1)').run()
    expect(await stale()).toBe(1)
  })

  it("loads the catalog again after CREATE TABLE and ALTER TABLE, and asks nothing SQLite can't run", async () => {
    const { db } = open(TWO_ROWS)
    refused.length = 0
    db.exec('create table u (id integer primary key)')
    db.exec('alter table u add column x text')
    db.exec('alter table u add column old text')
    // SQLite drops no column a trigger names, the change log's included.
    db.exec('alter table u drop column old')
    db.prepare("insert into u values (1, 'a')").run()
    const stale = await watch(db, 'select * from u where id = 1')
    db.prepare("update u set x = 'b' where id = 1").run()
    expect(await stale()).toBe(1)
    expect(refused).toEqual([])
  })

  it('writes to a table whose column another program renamed, and announces it', async () => {
    const { db, path } = open(TWO_ROWS)
    const insert = db.prepare('insert into t (id) values (?)')
    insert.run(3)
    const other = new Database(path)
    other.exec('alter table t rename column x to y')
    other.close()
    insert.run(4)
    const stale = await watch(db, "select id from t where y = 'z'")
    db.prepare("update t set y = 'c' where id = 1").run()
    expect(await stale()).toBe(0)
    db.prepare("update t set y = 'z' where id = 1").run()
    expect(await stale()).toBe(1)
  })

  it('runs every statement beside a view whose table was dropped, and announces a write to a join of another view', async () => {
    const { path } = open(`create table t (id integer primary key, list text); insert into t values (1, 'a');
      create table u (list text); insert into u values ('a'), ('b');
      create view counted as select list, count(*) as n from u group by list;
      create table old (id integer); create view stale as select id from old; drop table old`)
    // A new connection, where SQLite tells the columns of neither view.
    const db = connect(path)
    const joined = await watch(db, 'select id, n from t natural join counted where t.id = 1')
    db.prepare("insert into t values (2, 'a')").run()
    expect(await joined()).toBe(0)
    db.prepare("update t set list = 'c' where id = 1").run()
    expect(await joined()).toBe(1)
    expect(() => db.prepare('select * from stale').all()).toThrow('no such table: main.old')
  })

  it('announces the writes to a table that one connection dropped and another made again', async () => {
    const create = 'create table t (id integer primary key)'
    const { db, path } = open(create)
    const other = connect(path)
    for (const connection of [db, other]) connection.prepare('insert into t default values').run()
    other.exec('drop table t')
    db.exec(create)
    const count = await watch(db, 'select count(*) from t')
    db.prepare('insert into t default values').run()
    expect(await count()).toBe(1)
  })

  it('announces a write after a rollback of the first transaction since another program changed the schema', async () => {
    const { db, path } = open(`${TWO_ROWS}; create table wide (a, b, c)`)
    const update = () => db.exec("update t set x = x || 'c' where id = 1")
    update()
    const other = new Database(path)
    other.exec('alter table wide add column d')
    update()
    other.exec('alter table wide drop column d')
    other.close()
    db.exec('begin')
    update()
    db.exec('rollback')
    const stale = await watch(db, 'select * from t where id = 1')
    update()
    expect(await stale()).toBe(1)
  })

  it('rebuilds a table in a transaction, as migrations do, after another program dropped one', () => {
    const { db, path } = open(`${TWO_ROWS}; create table dropped (id integer primary key)`)
    db.exec('insert into dropped values (1)')
    const other = new Database(path)
    other.exec('drop table dropped')
    other.close()
    db.exec("update t set x = 'c' where id = 1")
    db.exec('begin; create table rebuilt (id integer primary key, x text not null)')
    db.exec('insert into rebuilt select id, x from t; drop table t; alter table rebuilt rename to t; commit')
    expect(db.prepare('select x from t').all()).toEqual([{ x: 'c' }, { x: 'b' }])
  })

  it('announces a schema change a transaction makes once, when it commits', async () => {
    const { db, path } = open(`pragma journal_mode = wal; ${TWO_ROWS}`)
    const migrating = connect(path)
    const stale = await watch(db, 'select * from t')
    migrating.exec('begin; create table added (id integer primary key)')
    db.prepare('select * from t').all()
    migrating.exec('insert into added values (1)')
    expect(await stale()).toBe(0)
    migrating.exec('commit')
    expect(await stale()).toBe(1)
  })

  it('announces the rollback of a transaction that changed the schema to the reads made in it', async () => {
    const { db } = open(TWO_ROWS)
    await watch(db, 'select * from t')
    db.exec("begin; update t set x = 'c' where id = 1; create index by_x on t (x)")
    const stale = await watch(db, 'select * from t')
    db.exec('rollback')
    expect(await stale()).toBe(1)
  })

  it('leaves changes() as the app wrote it once another connection changed the schema', () => {
    const { db, path } = open(`pragma journal_mode = wal; ${TWO_ROWS}`)
    const other = connect(path)
    db.exec('begin')
    // One row less than the change log keeps before it's cleared.
    for (let i = 0; i < 19; i++) db.exec('insert into t default values')
    other.exec('create temp table added (id integer)')
    db.exec('insert into t default values')
    expect(db.prepare('select changes() as n').all()).toEqual([{ n: 1 }])
  })

  it('writes on a connection opened after another program changed the schema', () => {
    const { db, path } = open(`${TWO_ROWS}; create table dropped (id integer primary key)`)
    db.exec('insert into dropped values (1)')
    const other = new Database(path)
    other.exec('drop table dropped; alter table t rename column x to y')
    other.close()
    const opened = connect(path)
    opened.exec("update t set y = 'c' where id = 1")
    expect(opened.prepare('select y from t').all()).toEqual([{ y: 'c' }, { y: 'b' }])
  })

  it('announces a write to a table whose trigger fills a full-text index, to the reads of the index', async () => {
    const { db } = open(`create table t (id integer primary key, x text); create virtual table search using fts5(x);
      create trigger filled after insert on t begin insert into search (rowid, x) values (new.id, new.x); end`)
    const found = await watch(db, "select rowid from search where search match 'milk'")
    const other = await watch(db, 'select x from t where id = 9')
    db.prepare("insert into t values (1, 'buy milk')").run()
    expect([await found(), await other()]).toEqual([1, 0])
  })

  it('compares a value as the table created again compares it, once the reads of the dropped one are gone', async () => {
    const { db } = open('create table t (id integer primary key, v text)')
    const before = await watch(db, "select * from t where v = 'xx'")
    db.prepare("insert into t (v) values ('xx')").run()
    expect(await before()).toBe(1)
    db.exec('drop table t; create table t (id integer primary key, v text collate nocase)')
    const after = await watch(db, "select * from t where v = 'xx'")
    db.prepare("insert into t (v) values ('yy')").run()
    expect(await after()).toBe(0)
    db.prepare("insert into t (v) values ('XX')").run()
    expect(await after()).toBe(1)
  })

  // `min()` drops the column's `NOCASE`: 'Bb' sorts before 'bb'.
  it('announces a write that takes a group out of a HAVING by the case of its min()', async () => {
    const { db } = open(
      "create table t (id integer primary key, v text collate nocase); insert into t (v) values ('bb')",
    )
    const read = "select id from t group by id having min(v) >= 'bb'"
    const stale = await watch(db, read)
    db.exec("update t set v = 'Bb'")
    expect(db.prepare(read).all()).toEqual([])
    expect(await stale()).toBe(1)
  })

  it('reads the rows of a SELECT DISTINCT of a NOCASE column as an ordinary read does', async () => {
    const { db } = open(
      "create table t (id integer primary key, v text collate nocase); insert into t (v) values ('bb'), ('BB')",
    )
    const text = 'select distinct v from t'
    const { sent, stale } = await liveRead(async () => db.prepare(text).all())
    expect(sent).toEqual(db.prepare(text).all())
    db.prepare("insert into t (v) values ('cc')").run()
    await settled()
    expect(stale()).toBe(1)
  })

  it('reads a column named as a hidden one as an ordinary read does', async () => {
    const { db } = open(TWO_ROWS)
    const text = 'select x as "__live_0" from t where id = 1'
    const { sent } = await liveRead(async () => db.prepare(text).all())
    expect(sent).toEqual(db.prepare(text).all())
  })

  it('writes row by row to a table once ROLLBACK TO, then ROLLBACK, undid a change of its columns', async () => {
    const { db } = open(TWO_ROWS)
    const first = await watch(db, 'select * from t where id = 1')
    const second = await watch(db, 'select * from t where id = 2')
    const update = () => db.exec("update t set x = x || 'c' where id = 1")
    db.exec('begin; savepoint s; alter table t add column y text')
    update()
    db.exec('rollback to s')
    update()
    db.exec('commit')
    expect([await first(), await second()]).toEqual([1, 0])
    const third = await watch(db, 'select * from t where id = 1')
    db.exec('begin; alter table t add column y text')
    update()
    db.exec('rollback')
    update()
    expect([await third(), await second()]).toEqual([1, 0])
  })

  it('announces no change twice once a transaction rolled back', async () => {
    const { db } = open(TWO_ROWS)
    db.prepare("update t set x = 'c' where id = 1").run()
    const first = await watch(db, 'select * from t where id = 1')
    db.exec('begin')
    db.prepare("update t set x = 'd' where id = 2").run()
    expect(() => db.prepare("insert or rollback into t values (2, 'e')").run()).toThrow()
    expect(await first()).toBe(0)
  })

  it('captures a connection that ran statements before its file was wrapped', async () => {
    // Another file wrapped first: every connection's statements pass through the capture.
    open(TWO_ROWS)
    const { db, path } = open(TWO_ROWS, 'later')
    liveDatabaseOfFile(path, {})
    const stale = await watch(db, 'select * from t')
    db.prepare("update t set x = 'c' where id = 1").run()
    expect(await stale()).toBe(1)
  })

  it('announces a value of a STRICT ANY column, which compares by its own type', async () => {
    const { db } = open('create table t (id integer primary key, x any) strict')
    const stale = await watch(db, "select * from t where x < '3'")
    db.prepare('insert into t values (1, 10)').run()
    expect(db.prepare("select id from t where x < '3'").all()).toEqual([{ id: 1 }])
    expect(await stale()).toBe(1)
  })

  it("announces a value stored as another type than its column's, which compares by type first", async () => {
    const { db } = open('create table t (id integer primary key, x text, n integer)')
    const text = await watch(db, "select id from t where x <> 'a'")
    const number = await watch(db, 'select id from t where n <> 0')
    db.prepare("insert into t values (1, x'61', '')").run()
    expect(db.prepare("select typeof(x) as x, typeof(n) as n from t where x <> 'a' and n <> 0").all()).toEqual([
      { x: 'blob', n: 'text' },
    ])
    expect([await text(), await number()]).toEqual([1, 1])
  })

  it('announces the writes of a row whose primary key has a NULL, and nothing to a read of another row', async () => {
    const { db } = open(`create table t (a integer not null, b integer, x text, primary key (a, b));
      insert into t values (1, 3, 'one'), (2, null, 'two'), (3, null, 'three')`)
    const [deleted, updated, other] = [
      await watch(db, 'select * from t where a = 2'),
      await watch(db, 'select * from t where a = 3'),
      await watch(db, 'select * from t where a = 1'),
    ]
    db.prepare('delete from t where a = 2').run()
    db.prepare('update t set b = 3 where a = 3').run()
    expect(db.prepare('select a, b from t').all()).toEqual([
      { a: 1, b: 3 },
      { a: 3, b: 3 },
    ])
    expect([await deleted(), await updated(), await other()]).toEqual([1, 1, 0])
  })

  it("announces a change of a BLOB's bytes, which may not be text, and nothing when they stay", async () => {
    const { db } = open("create table t (id integer primary key, data blob); insert into t values (1, x'ff0001')")
    const stale = await watch(db, 'select * from t where id = 1')
    db.prepare("update t set data = x'ff0001' where id = 1").run()
    expect(await stale()).toBe(0)
    db.prepare("update t set data = x'fe0001' where id = 1").run()
    expect(await stale()).toBe(1)
  })

  it("announces a row sorting before a page's last row, stored as another type than its column's", async () => {
    const { db } = open("create table t (id integer primary key, n integer); insert into t values (1, '')")
    const stale = await watch(db, 'select id, n from t order by n limit 1')
    db.prepare('insert into t values (2, 5)').run()
    expect(db.prepare('select id from t order by n limit 1').all()).toEqual([{ id: 2 }])
    expect(await stale()).toBe(1)
  })

  it('reads a live row through get() returning it as an array, without its hidden columns', async () => {
    const { db } = open(TWO_ROWS)
    const { sent } = await liveRead(async () => {
      const statement = db.prepare('select x from t order by x limit 1')
      statement.setReturnArrays(true)
      return statement.get()
    })
    expect(sent).toEqual(['a'])
  })

  it.each([
    [
      'ordered by a column the write changes',
      'select id, rank() over (order by score) as r from p',
      'update p set score = 3 where id = 1',
    ],
    [
      'named, ordered by a column the write changes',
      'select id, rank() over w as r from p window w as (order by score)',
      'update p set score = 3 where id = 1',
    ],
    [
      'ordered by what a subquery reads',
      'select id, row_number() over (order by id * (select max(id) from b)) as r from p',
      'insert into b values (-1)',
    ],
  ])('announces a write to a read with a window %s', async (_, text, write) => {
    const { db } = open(`create table p (id integer primary key, score integer); insert into p values (1, 1), (2, 2);
      create table b (id integer primary key); insert into b values (1)`)
    const stale = await watch(db, text)
    db.exec(write)
    expect(await stale()).toBe(1)
  })

  it.each([
    [
      'of a column of a table before it',
      'select t.id, j.value from t, json_each(t.tags) j where t.user_id = 1',
      `update t set tags = '["b"]' where id = 1`,
    ],
    [
      'of what a subquery reads',
      'select j.value from json_each((select json_group_array(id) from b)) j',
      'insert into b values (2)',
    ],
  ])('announces a write to what the arguments of a function in its FROM read, %s', async (_, text, write) => {
    const { db } =
      open(`create table t (id integer primary key, user_id integer, tags text); insert into t values (1, 1, '["a"]');
      create table b (id integer primary key); insert into b values (1)`)
    const stale = await watch(db, text)
    db.exec(write)
    expect(await stale()).toBe(1)
  })

  it.each([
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
      'the subquery a page is ordered by the name of',
      'select p.id, (select min(v) from c where c.pid = p.id) as k from p order by k nulls first, p.id limit 1',
      'update c set w = 1',
      'delete from c where id = 10',
    ],
    [
      'a SELECT DISTINCT ordered by another column',
      'select distinct x from n order by y',
      'update c set w = 1',
      "insert into n values (3, 'other', 0)",
    ],
    [
      'a SELECT DISTINCT whose page is ordered by another column',
      'select distinct x from n order by id limit 2',
      'update c set w = 1',
      "insert into n values (0, 'other', 0)",
    ],
    [
      'a SELECT DISTINCT ordered by its column',
      'select distinct x from n order by x',
      'update n set y = 5 where id = 1',
      "insert into n values (3, 'other', 0)",
    ],
    [
      'the rowid of a row',
      'select rowid from p where rowid = 1',
      'update c set w = 1',
      'update p set rowid = 5 where rowid = 1',
    ],
    [
      'the rowid of a row of an INTEGER PRIMARY KEY',
      'select rowid from n where rowid = 1',
      'update c set w = 1',
      'update n set rowid = 5 where rowid = 1',
    ],
    [
      'the column a page is ordered by the name of, which a * before the item named so lists',
      'select p.*, p.id as v, p.id as stable from p order by v limit 1',
      'update c set w = 1',
      'insert into p values (5, 0)',
    ],
    [
      'the item a page is ordered by the name of, before a * listing a column so named',
      'select p.id as v, p.*, p.id as stable from p order by v limit 1',
      'update p set v = 0 where id = 3',
      'delete from p where id = 1',
    ],
    [
      'the column a page is ordered by the name of, which a * lists past a column of that name',
      'select p.v, p.*, p.id as v, p.id as stable from p order by v limit 1',
      'update c set w = 1',
      'insert into p values (5, 0)',
    ],
    [
      "the column a page is ordered by the name of, which a * lists past another table's column of that name",
      'select c.v, p.* from p join c on p.id = c.pid order by v limit 1',
      'update c set w = 1',
      'insert into c values (12, 4, 99, 0)',
    ],
    [
      'the item a page is ordered by the name of, past a column of that name',
      'select p.v, p.id as v from p order by v limit 1',
      'update p set v = 0 where id = 3',
      'delete from p where id = 1',
    ],
    [
      'the item a page is ordered by the name of, past a * listing no column so named',
      'select p.*, p.id as other from p order by other limit 1',
      'update p set v = 0 where id = 3',
      'delete from p where id = 1',
    ],
    [
      'the column a page is ordered by the name of, which a * lists',
      'select * from p order by v limit 1',
      'update p set v = 9 where id = 3',
      'update p set v = 0 where id = 3',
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
  ])('reads the rows an ordinary read does, and watches %s', async (_, text, quiet, write) => {
    const { db, path } = open(
      `create table p (id int primary key, v int); create table c (id int primary key, pid int, v int, w int);
      create table n (id integer primary key, x text, y int);
      insert into p values (1, 2), (2, 3), (3, 4), (4, 1); insert into c values (10, 1, 1, 0), (11, 2, 2, 0);
      insert into n values (1, 'same', 1), (2, 'same', 2)`,
      'later',
    )
    const unwrapped = db.prepare(text).all()
    liveDatabaseOfFile(path, {})
    const { sent, stale } = await liveRead(async () => db.prepare(text).all())
    expect(sent).toEqual(unwrapped)
    db.exec(quiet)
    await settled()
    expect(stale()).toBe(0)
    db.exec(write)
    await settled()
    expect(db.prepare(text).all()).not.toEqual(unwrapped)
    expect(stale()).toBe(1)
  })

  it("logs a connection's writes once its change log was set up, after a setup that failed", async () => {
    const { db, path } = open(TWO_ROWS)
    const stale = await watch(db, 'select x from t where id = 1')
    const other = connect(path)
    refusedOnce = 'CREATE TEMP TRIGGER'
    try {
      expect(() => other.exec("update t set x = 'c' where id = 1")).toThrow(REFUSAL)
    } finally {
      refusedOnce = undefined
    }
    other.exec("update t set x = 'd' where id = 1")
    expect(await stale()).toBe(1)
  })
})

describe('a better-sqlite3 database', () => {
  it('announces nothing when pragma() reads a setting or tidies the file, and a write row by row after it set temp_store, however spelled', async () => {
    const sqlite = new Database(':memory:')
    sqlite.exec("create table t (id integer primary key, x text); insert into t values (1, 'a'), (2, 'b')")
    let published = 0
    const transport: BroadcastTransport = {
      listen: () => () => {},
      listenBinary: () => () => {},
      send: () => ({ seq: ++published, timestamp: 0 }),
      sendBinary: () => ({ seq: 0, timestamp: 0 }),
    }
    const db = liveDrizzle(drizzle({ client: sqlite }), { transport })
    const t = sqliteTable('t', { id: integer('id').primaryKey(), x: text('x') })
    /** Sends a live read of row 1 and one of row 2: how many stale signals each got. */
    const watched = async () => {
      const read = (id: number) => sendLive(() => db.select().from(t).where(eq(t.id, id)).live())
      const [one, two] = [await read(1), await read(2)]
      return () => [one.stale(), two.stale()]
    }
    const unchanged = await watched()
    expect(sqlite.pragma('user_version', { simple: true })).toBe(0)
    expect(sqlite.pragma('data_version', { simple: true })).toBe(1)
    sqlite.pragma('wal_checkpoint(TRUNCATE)')
    await settled()
    expect([published, unchanged()]).toEqual([0, [0, 0]])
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
      expect(stale()).toEqual([1, 0])
    }
    sqlite.close()
  })
})
