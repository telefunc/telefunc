// Each kind of Drizzle read ends with `.live()`: it resolves to what the read gives, and goes stale only for a write to
// the rows it read.

import Database from 'better-sqlite3'
import { eq, relations, sql } from 'drizzle-orm'
import { drizzle as drizzleBetterSqlite3 } from 'drizzle-orm/better-sqlite3'
import { drizzle as drizzleD1 } from 'drizzle-orm/d1'
import * as pg from 'drizzle-orm/pg-core'
import { drizzle } from 'drizzle-orm/pglite'
import * as sqlite from 'drizzle-orm/sqlite-core'
import { expect, test } from 'vitest'
import { checkReads } from '../../test/checkReads.js'
import { d1Database } from '../../test/d1Database.js'
import { sendLive, settled } from '../../test/liveRead.js'
import { emptyPGlite } from '../../test/pglite.js'
import { liveDrizzle } from './postgres.js'
import { liveDrizzle as liveDrizzleSqlite } from './sqlite.js'

const LISTS = `
  CREATE TABLE lists (id integer PRIMARY KEY, name text NOT NULL);
  CREATE TABLE todos (id integer PRIMARY KEY, list_id integer NOT NULL REFERENCES lists (id), text text NOT NULL);
  INSERT INTO lists (id, name) VALUES (1, 'home'), (2, 'work');
  INSERT INTO todos (id, list_id, text) VALUES (1, 1, 'dishes'), (2, 2, 'mail');`
const DISHES = { id: 1, listId: 1, text: 'dishes' }
const HOME = { id: 1, name: 'home', todos: [DISHES] }

test('on Postgres', async () => {
  const lists = pg.pgTable('lists', { id: pg.integer().primaryKey(), name: pg.text().notNull() })
  const todos = pg.pgTable('todos', {
    id: pg.integer().primaryKey(),
    listId: pg.integer('list_id').notNull(),
    text: pg.text().notNull(),
  })
  const schema = {
    lists,
    todos,
    listRelations: relations(lists, ({ many }) => ({ todos: many(todos) })),
    todoRelations: relations(todos, ({ one }) => ({
      list: one(lists, { fields: [todos.listId], references: [lists.id] }),
    })),
  }
  const client = await emptyPGlite()
  await client.exec(LISTS)
  const db = liveDrizzle(drizzle({ client, schema }))
  const ofList = db
    .select()
    .from(todos)
    .where(eq(todos.listId, sql.placeholder('listId')))
    .prepare('of_list')
  const withTodos = db.query.lists.findMany({ where: eq(lists.id, sql.placeholder('id')), with: { todos: true } })
  await checkReads(
    {
      select: [() => db.select().from(todos).where(eq(todos.listId, 1)).live(), [DISHES]],
      'prepared select': [() => ofList.live({ listId: 1 }), [DISHES]],
      findMany: [() => db.query.lists.findMany({ where: eq(lists.id, 1), with: { todos: true } }).live(), [HOME]],
      findFirst: [() => db.query.lists.findFirst({ where: eq(lists.id, 1), with: { todos: true } }).live(), HOME],
      'prepared findMany': [() => withTodos.prepare('with_todos').live({ id: 1 }), [HOME]],
      $count: [() => db.$count(todos, eq(todos.listId, 1)).live(), 1],
      execute: [() => db.execute(sql`SELECT text FROM todos WHERE list_id = ${1}`).live(), [{ text: 'dishes' }]],
    },
    (id, listId) => db.insert(todos).values({ id, listId, text: 'new' }),
  )
})

const lists = sqlite.sqliteTable('lists', { id: sqlite.integer().primaryKey(), name: sqlite.text().notNull() })
const todos = sqlite.sqliteTable('todos', {
  id: sqlite.integer().primaryKey(),
  listId: sqlite.integer('list_id').notNull(),
  text: sqlite.text().notNull(),
})
const schema = {
  lists,
  todos,
  listRelations: relations(lists, ({ many }) => ({ todos: many(todos) })),
  todoRelations: relations(todos, ({ one }) => ({
    list: one(lists, { fields: [todos.listId], references: [lists.id] }),
  })),
}

test('on SQLite, on a driver that answers at once', async () => {
  const client = new Database(':memory:')
  client.exec(LISTS)
  const sent: string[] = []
  const logger = { logQuery: (text: string) => sent.push(text) }
  const db = liveDrizzleSqlite(drizzleBetterSqlite3({ client, schema, logger }))
  expect(sent).toEqual([])
  const ofList = db
    .select()
    .from(todos)
    .where(eq(todos.listId, sql.placeholder('listId')))
    .prepare()
  await checkReads(
    {
      select: [() => db.select().from(todos).where(eq(todos.listId, 1)).live(), [DISHES]],
      'prepared select': [() => ofList.live({ listId: 1 }), [DISHES]],
      findMany: [() => db.query.lists.findMany({ where: eq(lists.id, 1), with: { todos: true } }).live(), [HOME]],
      findFirst: [() => db.query.lists.findFirst({ where: eq(lists.id, 1), with: { todos: true } }).live(), HOME],
      $count: [() => db.$count(todos, eq(todos.listId, 1)).live(), 1],
    },
    async (id, listId) => db.insert(todos).values({ id, listId, text: 'new' }),
  )
})

test('in a synchronous transaction, a read runs before what comes after it', async () => {
  const client = new Database(':memory:')
  client.exec(LISTS)
  const db = liveDrizzleSqlite(drizzleBetterSqlite3({ client, schema }))
  const { sent, stale } = await sendLive(() => {
    const { list } = db.transaction((tx) => ({ list: tx.select().from(todos).where(eq(todos.listId, 1)).live() }))
    db.update(todos).set({ text: 'floors' }).where(eq(todos.id, 1)).run()
    return list
  })
  expect(sent).toEqual([DISHES])
  await settled()
  expect(stale()).toBe(1)
})

test('on SQLite, on a driver that returns promises', async () => {
  const db = liveDrizzleSqlite(drizzleD1(d1Database(LISTS), { schema }))
  await checkReads(
    {
      select: [() => db.select().from(todos).where(eq(todos.listId, 1)).live(), [DISHES]],
      findMany: [() => db.query.lists.findMany({ where: eq(lists.id, 1), with: { todos: true } }).live(), [HOME]],
      findFirst: [() => db.query.lists.findFirst({ where: eq(lists.id, 1), with: { todos: true } }).live(), HOME],
      $count: [() => db.$count(todos, eq(todos.listId, 1)).live(), 1],
      all: [() => db.all(sql`SELECT text FROM todos WHERE list_id = ${1}`).live(), [{ text: 'dishes' }]],
      get: [() => db.get(sql`SELECT text FROM todos WHERE list_id = ${1}`).live(), { text: 'dishes' }],
    },
    (id, listId) => db.insert(todos).values({ id, listId, text: 'new' }),
  )
})
