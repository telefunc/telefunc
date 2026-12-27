// Type checks of the public API, run by `pnpm run test:types`, and on TypeScript 6 by `pnpm run test:released-api`: each
// `.live()` is typed by its ORM's own rows, and forgetting it is a compile error where the client consumes the
// telefunction.

import type { D1Database } from '@cloudflare/workers-types'
import { defineContract, postgres17, postgresDriver } from '@prisma/orm-postgres/contract-builder'
import type { Collection } from '@prisma/orm-postgres/orm-client'
import postgres from '@prisma/orm-postgres/runtime'
import { contractFromJson } from '@prisma/orm-postgres/static'
import { defineContract as defineSqliteContract, sqlite3_39, sqliteDriver } from '@prisma/orm-sqlite/contract-builder'
import sqlite from '@prisma/orm-sqlite/runtime'
import { InfiniteQueryObserver, type QueryClient, QueryObserver } from '@tanstack/query-core'
import { eq, relations } from 'drizzle-orm'
import type { BetterSQLite3Database } from 'drizzle-orm/better-sqlite3'
import { drizzle as drizzleD1 } from 'drizzle-orm/d1'
import { drizzle } from 'drizzle-orm/node-postgres'
import { migrate } from 'drizzle-orm/node-postgres/migrator'
import { boolean, integer, type PgDatabase, pgTable, serial, text } from 'drizzle-orm/pg-core'
import { drizzle as drizzlePostgresJs, type PostgresJsDatabase } from 'drizzle-orm/postgres-js'
import * as sqliteCore from 'drizzle-orm/sqlite-core'
import { Kysely, PostgresDialect, type QueryResult, sql } from 'kysely'
import pg from 'pg'
import postgresJs from 'postgres'
import postgresJs3 from 'postgres3'
import { derived, type Live } from '../src/index.js'
import { liveDrizzle } from '../src/orm/drizzle/postgres.js'
import * as drizzleOnSqlite from '../src/orm/drizzle/sqlite.js'
import { liveKysely } from '../src/orm/kysely/postgres.js'
import * as kyselyOnSqlite from '../src/orm/kysely/sqlite.js'
import { livePrisma } from '../src/orm/prisma/postgres.js'
import * as onSqlite from '../src/orm/prisma/sqlite.js'
import { watch } from '../src/integrations/tanstack-query/watch.js'

type Todo = { id: number; userId: number; text: string; done: boolean }
type Same<A, B> = [A] extends [B] ? ([B] extends [A] ? true : false) : false
const same = <A, B>(_: Same<A, B>) => {}
/** A wrapped database goes wherever its ORM's own does. */
const takes = <Database>(_: Database) => {}

const pool = new pg.Pool()
const todos = pgTable('todos', {
  id: serial('id').primaryKey(),
  userId: integer('user_id').notNull(),
  text: text('text').notNull(),
  done: boolean('done').notNull(),
})
const users = pgTable('users', { id: serial('id').primaryKey(), name: text('name').notNull() })

// ── Drizzle: `.live()` stays on every step, with Drizzle's own rows ──
const db = liveDrizzle(drizzle({ client: pool }))
liveDrizzle(drizzlePostgresJs({ client: postgresJs('postgres://localhost/app') }))
declare const onPostgresJs3: PostgresJsDatabase & { $client: postgresJs3.Sql }
liveDrizzle(onPostgresJs3)
async function drizzleReads() {
  const all = await db.select().from(todos).live()
  same<typeof all, Live<Todo[]>>(true)
  const page = await db
    .select({ id: todos.id, text: todos.text })
    .from(todos)
    .where(eq(todos.userId, 1))
    .orderBy(todos.id)
    .limit(10)
    .live()
  same<typeof page, Live<{ id: number; text: string }[]>>(true)
  const joined = await db.select().from(todos).leftJoin(users, eq(users.id, todos.userId)).live()
  same<typeof joined, Live<{ todos: Todo; users: { id: number; name: string } | null }[]>>(true)
  const distinct = await db.selectDistinct().from(todos).live()
  same<typeof distinct, Live<Todo[]>>(true)
  const distinctOn = await db.selectDistinctOn([todos.userId], { userId: todos.userId }).from(todos).live()
  same<typeof distinctOn, Live<{ userId: number }[]>>(true)
  const open = db.$with('open').as(db.select().from(todos).where(eq(todos.done, false)))
  const fromCte = await db.with(open).select().from(open).live()
  same<typeof fromCte, Live<Todo[]>>(true)
  const fromCteDistinct = await db.with(open).selectDistinct({ id: open.id }).from(open).live()
  same<typeof fromCteDistinct, Live<{ id: number }[]>>(true)
  const inTransaction = await db.transaction((tx) => tx.select({ id: todos.id }).from(todos).live())
  same<typeof inTransaction, Live<{ id: number }[]>>(true)
  const inSavepoint = await db.transaction((tx) => tx.transaction((sp) => sp.selectDistinct().from(todos).live()))
  same<typeof inSavepoint, Live<Todo[]>>(true)
  const prepared = await db.select({ id: todos.id }).from(todos).prepare('ids').live()
  same<typeof prepared, Live<{ id: number }[]>>(true)
  const count = await db.$count(todos, eq(todos.done, false)).live()
  same<typeof count, Live<number>>(true)
  const raw = await db.execute<{ id: number }>('SELECT id FROM todos').live()
  same<typeof raw, Live<{ id: number }[]>>(true)
  const plain = await db.select().from(todos).where(eq(todos.done, false))
  same<typeof plain, Todo[]>(true)
  await db.insert(todos).values({ userId: 1, text: 'a', done: false })
  await migrate(db, { migrationsFolder: 'drizzle' })
}

// `db.query`, with the rows and relations each read asks for.
const usersRelations = relations(users, ({ many }) => ({ todos: many(todos) }))
const todosRelations = relations(todos, ({ one }) => ({
  user: one(users, { fields: [todos.userId], references: [users.id] }),
}))
const rawRelational = drizzle({ client: pool, schema: { users, todos, usersRelations, todosRelations } })
const relational = liveDrizzle(rawRelational)
takes<typeof rawRelational>(relational)
async function drizzleRelations() {
  const [rawUsers, rawTodo, liveUsers, liveTodo, prepared, inTransaction] = await Promise.all([
    rawRelational.query.users.findMany({ columns: { name: true }, with: { todos: { limit: 5 } } }),
    rawRelational.query.todos.findFirst({ with: { user: true } }),
    relational.query.users.findMany({ columns: { name: true }, with: { todos: { limit: 5 } } }).live(),
    relational.query.todos.findFirst({ with: { user: true } }).live(),
    relational.query.todos
      .findFirst({ with: { user: true } })
      .prepare('first')
      .live(),
    relational.transaction((tx) => tx.query.todos.findFirst({ with: { user: true } }).live()),
  ])
  same<typeof liveUsers, Live<typeof rawUsers>>(true)
  same<(typeof liveUsers.data)[number]['todos'][number]['text'], string>(true)
  same<typeof liveTodo, Live<typeof rawTodo>>(true)
  same<typeof prepared, Live<typeof rawTodo>>(true)
  same<typeof inTransaction, Live<typeof rawTodo>>(true)
  await relational.transaction(async (tx) => takes<PgDatabase<any, any, any>>(tx))
  // @ts-expect-error A relation the schema doesn't have.
  relational.query.todos.findFirst({ with: { owner: true } })
  // @ts-expect-error Without a schema, `db.query` has no tables.
  db.query.todos
}

// ── Drizzle on SQLite: the same, with the driver's own result kind ──
const sqliteTodos = sqliteCore.sqliteTable('todos', {
  id: sqliteCore.integer().primaryKey(),
  userId: sqliteCore.integer().notNull(),
  text: sqliteCore.text().notNull(),
})
const sqliteUsers = sqliteCore.sqliteTable('users', {
  id: sqliteCore.integer().primaryKey(),
  name: sqliteCore.text().notNull(),
})
type SqliteTodo = { id: number; userId: number; text: string }
// better-sqlite3 runs each call at once, D1 returns a promise.
declare const rawSyncSqlite: BetterSQLite3Database & { $client: unknown }
const syncSqlite = drizzleOnSqlite.liveDrizzle(rawSyncSqlite)
declare const d1: D1Database
const rawAsyncSqlite = drizzleD1(d1)
const asyncSqlite = drizzleOnSqlite.liveDrizzle(rawAsyncSqlite)
takes<typeof rawAsyncSqlite>(asyncSqlite)
// @ts-expect-error On SQLite, `liveDrizzle()` comes from `@telefunc/live/drizzle/sqlite`.
liveDrizzle(rawSyncSqlite)
// @ts-expect-error On Postgres, `liveDrizzle()` comes from `@telefunc/live/drizzle/postgres`.
drizzleOnSqlite.liveDrizzle(drizzle({ client: pool }))
const sqliteSchema = {
  sqliteUsers,
  sqliteTodos,
  sqliteUsersRelations: relations(sqliteUsers, ({ many }) => ({ todos: many(sqliteTodos) })),
  sqliteTodosRelations: relations(sqliteTodos, ({ one }) => ({
    user: one(sqliteUsers, { fields: [sqliteTodos.userId], references: [sqliteUsers.id] }),
  })),
}
declare const rawSyncRelational: BetterSQLite3Database<typeof sqliteSchema> & { $client: unknown }
const syncRelational = drizzleOnSqlite.liveDrizzle(rawSyncRelational)
takes<typeof rawSyncRelational>(syncRelational)
const asyncRelational = drizzleOnSqlite.liveDrizzle(drizzleD1(d1, { schema: sqliteSchema }))
async function drizzleSqliteReads() {
  const all = await syncSqlite.select().from(sqliteTodos).live()
  same<typeof all, Live<SqliteTodo[]>>(true)
  // @ts-expect-error The rows are typed, not `any`.
  same<typeof all, Live<{ id: string }[]>>(true)
  const joined = await asyncSqlite
    .select({ text: sqliteTodos.text, name: sqliteUsers.name })
    .from(sqliteTodos)
    .leftJoin(sqliteUsers, eq(sqliteUsers.id, sqliteTodos.userId))
    .live()
  same<typeof joined, Live<{ text: string; name: string | null }[]>>(true)
  const distinct = await syncSqlite.selectDistinct({ userId: sqliteTodos.userId }).from(sqliteTodos).live()
  same<typeof distinct, Live<{ userId: number }[]>>(true)
  const open = asyncSqlite.$with('open').as(asyncSqlite.select().from(sqliteTodos))
  const fromCte = await asyncSqlite.with(open).select({ id: open.id }).from(open).live()
  same<typeof fromCte, Live<{ id: number }[]>>(true)
  const prepared = await syncSqlite.select({ id: sqliteTodos.id }).from(sqliteTodos).prepare().live()
  same<typeof prepared, Live<{ id: number }[]>>(true)
  const count = await syncSqlite.$count(sqliteTodos).live()
  same<typeof count, Live<number>>(true)
  const raw = await asyncSqlite.all<{ id: number }>('SELECT id FROM todos').live()
  same<typeof raw, Live<{ id: number }[]>>(true)
  // @ts-expect-error A sync driver returns the rows themselves.
  syncSqlite.all<{ id: number }>('SELECT id FROM todos').live()
  const [rawUsers, syncUsers, asyncUser] = await Promise.all([
    rawSyncRelational.query.sqliteUsers.findMany({ with: { todos: true } }),
    syncRelational.query.sqliteUsers.findMany({ with: { todos: true } }).live(),
    asyncRelational.query.sqliteUsers.findFirst({ with: { todos: true } }).live(),
  ])
  same<typeof syncUsers, Live<typeof rawUsers>>(true)
  same<typeof asyncUser, Live<(typeof rawUsers)[number] | undefined>>(true)
  // A transaction returns what the unwrapped database's does: its callback's result, at once on a sync driver.
  const syncTransaction = syncSqlite.transaction((tx) => tx.select().from(sqliteTodos).all())
  same<typeof syncTransaction, SqliteTodo[]>(true)
  const rawSyncTransaction = rawSyncSqlite.transaction((tx) => tx.select().from(sqliteTodos).all())
  same<typeof syncTransaction, typeof rawSyncTransaction>(true)
  const asyncTransaction = asyncSqlite.transaction(async (tx) => tx.select().from(sqliteTodos))
  const rawAsyncTransaction = rawAsyncSqlite.transaction(async (tx) => tx.select().from(sqliteTodos))
  same<typeof asyncTransaction, typeof rawAsyncTransaction>(true)
  syncSqlite.transaction((tx) => takes<sqliteCore.BaseSQLiteDatabase<any, any>>(tx))
  const inTransaction = await asyncSqlite.transaction(async (tx) => tx.select().from(sqliteTodos).live())
  same<typeof inTransaction, Live<SqliteTodo[]>>(true)
}

// ── Kysely ──
type DB = { todos: Todo }
const unwrappedKdb = new Kysely<DB>({ dialect: new PostgresDialect({ pool }) })
const kdb = liveKysely(unwrappedKdb, pool)
takes<typeof unwrappedKdb>(kdb)
liveKysely(unwrappedKdb, postgresJs('postgres://localhost/app'))
liveKysely(unwrappedKdb, postgresJs3('postgres://localhost/app'))
kyselyOnSqlite.liveKysely(unwrappedKdb, d1)
async function kyselyReads() {
  const rows = await kdb
    .selectFrom('todos')
    .select(['id', 'text'])
    .where('userId', '=', 1)
    .orderBy('id')
    .execute()
    .live()
  same<typeof rows, Live<{ id: number; text: string }[]>>(true)
  const query = kdb.selectFrom('todos').selectAll().where('id', '=', 1)
  const first = await query.executeTakeFirst().live()
  same<typeof first, Live<Todo | undefined>>(true)
  const found = await query.executeTakeFirstOrThrow(() => new Error('No such to-do')).live()
  same<typeof found, Live<Todo>>(true)
  const union = await query.select('id').union(kdb.selectFrom('todos').selectAll()).execute().live()
  same<typeof union, Live<Todo[]>>(true)
  const raw = await sql<{ id: number }>`select id from todos`.execute(kdb).live()
  same<typeof raw, Live<QueryResult<{ id: number }>>>(true)
  // Without `.live()`, typed as Kysely types it.
  const [plain, unwrapped] = [kdb.selectFrom('todos'), unwrappedKdb.selectFrom('todos')]
  const plainRows = await plain.select('id').execute()
  const unwrappedRows = await unwrapped.select('id').execute()
  same<typeof plainRows, typeof unwrappedRows>(true)
  const plainFirst = await plain.leftJoin('todos as t', 't.id', 'todos.id').select('t.text').executeTakeFirst()
  const unwrappedFirst = await unwrapped.leftJoin('todos as t', 't.id', 'todos.id').select('t.text').executeTakeFirst()
  same<typeof plainFirst, typeof unwrappedFirst>(true)
  const plainRaw = await sql<{ id: number }>`select id from todos`.execute(kdb)
  same<typeof plainRaw, QueryResult<{ id: number }>>(true)
  const inTransaction = await kdb
    .transaction()
    .execute((tx) => sql<{ id: number }>`select id from todos`.execute(tx).live())
  same<typeof inTransaction, Live<QueryResult<{ id: number }>>>(true)
  // @ts-expect-error `.live()` on a Kysely that `liveKysely()` didn't wrap.
  await unwrappedKdb.selectFrom('todos').selectAll().execute().live()
  // @ts-expect-error Nor its `executeTakeFirst()`.
  await unwrappedKdb.selectFrom('todos').selectAll().executeTakeFirst().live()
  // @ts-expect-error Nor raw SQL.
  await sql<{ id: number }>`select id from todos`.execute(unwrappedKdb).live()
}

// ── Prisma 8 ──
type PrismaModels = { orm: { public: { Todo: Collection<any, 'Todo', Todo> } } }
declare const prisma: PrismaModels & {
  query(plan: object): PromiseLike<unknown[]>
  prepare(declaration: object, callback: () => object): Promise<object>
  transaction<R>(run: (tx: PrismaModels) => PromiseLike<R>): Promise<R>
  contract: { target: 'postgres'; roots: Record<string, { model: string; namespace: string }> }
}
const pdb = livePrisma(prisma, pool)
async function prismaReads() {
  const filtered = await pdb.orm.public.Todo.where({ userId: 1 }).all().live()
  same<typeof filtered, Live<Todo[]>>(true)
  const whole = await pdb.orm.public.Todo.limit(5).all().live()
  same<typeof whole, Live<Todo[]>>(true)
  const picked = await pdb.orm.public.Todo.select('id', 'text')
    .orderBy((t: any) => t.id.asc())
    .all()
    .live()
  // This stand-in client has no contract types, so a selected column's type is unknown.
  same<typeof picked, Live<{ id: unknown; text: unknown }[]>>(true)
}
// Every step that returns a collection keeps `.live()`, with the rows Prisma gives that step.
async function prismaSteps() {
  const { Todo } = pdb.orm.public
  const ordered = await Todo.orderBy((t: any) => t.id.asc())
    .all()
    .live()
  same<typeof ordered, Live<Todo[]>>(true)
  const paged = await Todo.orderBy((t: any) => t.id.asc())
    .offset(10)
    .limit(5)
    .all()
    .live()
  same<typeof paged, Live<Todo[]>>(true)
  const distinct = await Todo.distinct('text').all().live()
  same<typeof distinct, Live<Todo[]>>(true)
  const after = await Todo.orderBy((t: any) => t.id.asc())
    .cursor({ id: 1 })
    .all()
    .live()
  same<typeof after, Live<Todo[]>>(true)
  const selected = await Todo.select('id').all().live()
  same<typeof selected, Live<{ id: unknown }[]>>(true)
  const picked = await Todo.where({ userId: 1 }).select('id', 'text').limit(5).all().live()
  same<typeof picked, Live<{ id: unknown; text: unknown }[]>>(true)
  const inTransaction = await pdb.transaction((tx) => tx.orm.public.Todo.where({ userId: 1 }).all().live())
  same<typeof inTransaction, Live<Todo[]>>(true)
}
// A real contract: `select()` keeps what the steps before it typed, an included relation and an order.
const notesContract = defineContract(
  { requiredCapabilities: [...postgres17, ...postgresDriver] },
  ({ field, model, type, rel }) => ({
    models: {
      Todo: model('Todo', {
        fields: { id: field.column(type.Int()).id(), text: field.column(type.String()) },
        relations: { notes: rel.hasMany('Note', { by: 'todoId' }) },
      }).sql({ table: 'todos' }),
      Note: model('Note', {
        fields: {
          id: field.column(type.Int()).id(),
          todoId: field.column(type.Int()),
          text: field.column(type.String()),
        },
        relations: { todo: rel.belongsTo('Todo', { from: 'todoId', to: 'id' }) },
      }).sql({ table: 'notes' }),
    },
  }),
)
const rawNotes = postgres({ contract: notesContract, pg: pool })
const liveNotes = livePrisma(rawNotes, pool)
takes<typeof rawNotes>(liveNotes)
async function prismaSelectKeepsSteps() {
  const raw = await rawNotes.orm.public.Todo.include('notes').select('id').all()
  type Row = (typeof raw)[number]
  same<Row['notes'][number]['text'], string>(true)
  // Wrapping leaves ordinary reads typed as Prisma types them.
  const all = await liveNotes.orm.public.Todo.include('notes').select('id').all()
  same<typeof all, typeof raw>(true)
  // `include()` keeps `.live()` and `.all()`, with the rows Prisma gives them.
  const withNotes = await rawNotes.orm.public.Todo.include('notes').all()
  const liveAllWithNotes = await liveNotes.orm.public.Todo.include('notes').all()
  same<typeof liveAllWithNotes, typeof withNotes>(true)
  const liveWithNotes = await liveNotes.orm.public.Todo.include('notes').all().live()
  same<typeof liveWithNotes, Live<typeof withNotes>>(true)
  const included = await liveNotes.orm.public.Todo.include('notes').select('id').all().live()
  same<typeof included, Live<Row[]>>(true)
  // `cursor()` needs an order: `orderBy()` before `select()` still counts.
  const after = await liveNotes.orm.public.Todo.orderBy((t) => t.id.asc())
    .select('id')
    .cursor({ id: 1 })
    .all()
    .live()
  same<typeof after, Live<{ id: number }[]>>(true)
}
// The reads other methods run, typed as those type them.
async function prismaOtherReads() {
  const [raw, live] = [rawNotes.orm.public, liveNotes.orm.public]
  const rawFirst = await raw.Todo.include('notes').first({ id: 1 })
  const first = await live.Todo.include('notes').first({ id: 1 }).live()
  same<typeof first, Live<typeof rawFirst>>(true)
  const firstOrThrow = await live.Note.where({ todoId: 1 })
    .select('id')
    .firstOrThrow((note) => note.id.gt(1))
    .live()
  same<typeof firstOrThrow, Live<{ id: number }>>(true)
  const counted = await live.Note.where({ todoId: 1 })
    .aggregate((notes) => ({ count: notes.count() }))
    .live()
  same<typeof counted, Live<{ count: number }>>(true)
  const grouped = await live.Note.groupBy('todoId')
    .orderBy((note) => note.todoId.asc())
    .limit(3)
    .aggregate((notes) => ({ count: notes.count() }))
    .live()
  same<typeof grouped, Live<{ todoId: number; count: number }[]>>(true)
  const query = liveNotes.sql.public.notes.select('id', 'text').build()
  const queried = await liveNotes.query(query).live()
  same<typeof queried, Live<{ id: number; text: string }[]>>(true)
  const statement = await liveNotes.prepare({ id: 'pg/int4@1' }, ({ id }) =>
    live.Note.where((note) => note.id.eq(id)).prepared.first(),
  )
  const prepared = await liveNotes.transaction((tx) => statement.query(tx, { id: 1 }).live())
  same<typeof prepared, Live<{ id: number; todoId: number; text: string } | null>>(true)
  // @ts-expect-error A field the model doesn't have.
  void live.Todo.first({ title: 'a' })
  // What Prisma's own methods refuse.
  const [id, one] = [{ id: undefined }, live.Note.whereUnique({ id: 1 })]
  const uniqueNote = await one.first().live()
  same<typeof uniqueNote, Live<{ id: number; todoId: number; text: string } | null>>(true)
  // @ts-expect-error A value that may be undefined.
  void live.Todo.first(id)
  // @ts-expect-error The same.
  void live.Todo.firstOrThrow(id)
  // @ts-expect-error A filter that may be undefined.
  void live.Todo.first([{ id: 1 }][0])
  // @ts-expect-error An aggregate that isn't one.
  void live.Todo.aggregate(() => ({ count: 1 }))
  // @ts-expect-error The same, of groups.
  void live.Note.groupBy('todoId').aggregate(() => ({ count: 1 }))
  // @ts-expect-error A list of the one row `whereUnique()` finds.
  void one.all()
  // @ts-expect-error The same, after a selection.
  void one.select('id').all()
  // @ts-expect-error Aggregates of it.
  void one.aggregate((notes) => ({ count: notes.count() }))
  // @ts-expect-error Groups of it.
  void one.groupBy('todoId')
  // @ts-expect-error Groups are ordered by what they group by.
  live.Note.groupBy('todoId').orderBy((note) => note.text.asc())
}
const unwrappedPrisma = postgres({ contract: contractFromJson({}), pg: pool })
const wrappedPrisma = livePrisma(unwrappedPrisma, pool)
async function prismaScope() {
  // A contract read from JSON may lack any namespace or model.
  const todos = wrappedPrisma.orm.public?.Todo
  if (todos) await todos.where({}).all().live()
  const unwrappedTodos = unwrappedPrisma.orm.public?.Todo
  // @ts-expect-error `.live()` on a client that `livePrisma()` didn't wrap.
  if (unwrappedTodos) await unwrappedTodos.where({}).all().live()
}
// On SQLite, `db.orm` holds the models, typed by `@prisma/orm-sqlite`'s own types.
const sqliteNotes = defineSqliteContract(
  { requiredCapabilities: [...sqlite3_39, ...sqliteDriver] },
  ({ field, model, type, rel }) => ({
    models: {
      Todo: model('Todo', {
        fields: { id: field.column(type.Int()).id(), text: field.column(type.String()) },
        relations: { notes: rel.hasMany('Note', { by: 'todoId' }) },
      }).sql({ table: 'todos' }),
      Note: model('Note', {
        fields: {
          id: field.column(type.Int()).id(),
          todoId: field.column(type.Int()),
          text: field.column(type.String()),
        },
        relations: { todo: rel.belongsTo('Todo', { from: 'todoId', to: 'id' }) },
      }).sql({ table: 'notes' }),
    },
  }),
)
const rawSqlite = sqlite({ contract: sqliteNotes, path: 'app.db' })
const liveSqlite = onSqlite.livePrisma(rawSqlite, 'app.db')
takes<typeof rawSqlite>(liveSqlite)
// @ts-expect-error On SQLite, `livePrisma()` comes from `@telefunc/live/prisma/sqlite`.
livePrisma(rawSqlite, 'app.db')
async function prismaOnSqlite() {
  const filtered = await liveSqlite.orm.Todo.where((t) => t.id.eq(1))
    .all()
    .live()
  same<typeof filtered, Live<{ id: number; text: string }[]>>(true)
  // @ts-expect-error The rows are typed, not `any`.
  same<typeof filtered, Live<{ id: string }[]>>(true)
  const [raw, rawAll, liveAll, included] = await Promise.all([
    rawSqlite.orm.Todo.include('notes').select('id').all(),
    rawSqlite.orm.Todo.include('notes').all(),
    liveSqlite.orm.Todo.include('notes').all(),
    liveSqlite.orm.Todo.include('notes').select('id').all().live(),
  ])
  same<typeof liveAll, typeof rawAll>(true)
  same<typeof included, Live<typeof raw>>(true)
  const inTransaction = await liveSqlite.transaction(
    (tx) =>
      tx.orm.Note.where((n) => n.todoId.eq(1))
        .all()
        .live(),
    {
      timeout: 5000,
    },
  )
  same<typeof inTransaction, Live<{ id: number; todoId: number; text: string }[]>>(true)
}

// ── Composing on the server ──
async function onGetSummary(userId: number) {
  const list = await db.select().from(todos).where(eq(todos.userId, userId)).live()
  return derived(() => ({ open: list.data.filter((t) => !t.done).length }))
}
async function onGetTodos(userId: number) {
  return await db.select().from(todos).where(eq(todos.userId, userId)).live()
}
async function onGetTodosPlain(userId: number) {
  return await db.select().from(todos).where(eq(todos.userId, userId))
}

// ── Client ──
async function client() {
  const todos = await onGetTodos(1)
  same<typeof todos.data, Todo[]>(true)
  // `useSyncExternalStore(todos.onChange, () => todos.data)` takes it unbound.
  const subscribe: (onStoreChange: () => void) => () => void = todos.onChange
  // A library fetching it again itself takes `onStale()` unbound too.
  const onStale: (callback: () => void, opts?: { signal?: AbortSignal }) => () => void = todos.onStale
  const stop: () => void = todos.onClose((err) => same<typeof err, Error | null>(true), { signal: AbortSignal.abort() })
  const closed: Error | null = await todos.close()
  const isClosed: boolean = todos.isClosed
  // @ts-expect-error `data` is read-only.
  todos.data = []
}
const queryFn = watch(onGetTodos, 1)
same<Awaited<ReturnType<typeof queryFn>>, Todo[]>(true)
const summaryFn = watch(onGetSummary, 1)
same<Awaited<ReturnType<typeof summaryFn>>, { open: number }>(true)
// @ts-expect-error Forgetting `.live()`: the telefunction returns rows, not a `Live`.
watch(onGetTodosPlain, 1)
// @ts-expect-error The arguments are the telefunction's.
watch(onGetTodos, 'one')
declare const queryClient: QueryClient
const queryKey = ['todos']
new QueryObserver(queryClient, {
  queryKey,
  queryFn: watch(onGetTodos, 1),
  select: (rows) => rows.map((row) => row.text),
})
// @ts-expect-error An argument is missing.
new QueryObserver(queryClient, { queryKey, queryFn: watch(onGetTodos) })
async function onGetTodosPage(userId: number, after: number) {
  return await db.select().from(todos).where(eq(todos.userId, userId)).orderBy(todos.id).offset(after).limit(10).live()
}
const infinite = new InfiniteQueryObserver(queryClient, {
  queryKey,
  queryFn: watch(onGetTodosPage, 1),
  initialPageParam: 0,
  getNextPageParam: (page) => page.at(-1)?.id,
})
same<NonNullable<ReturnType<typeof infinite.getCurrentResult>['data']>['pages'], Todo[][]>(true)
new InfiniteQueryObserver(queryClient, {
  queryKey,
  // @ts-expect-error The page parameter is the telefunction's.
  queryFn: watch(onGetTodosPage, 1),
  initialPageParam: 'first',
  getNextPageParam: () => 'next',
})
