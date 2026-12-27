// Each kind of Prisma read ends with `.live()`, or runs with `live` in front of what runs it: it resolves to what the read
// gives, and goes stale only for a write to the rows it read.

import { defineContract, postgres17, postgresDriver } from '@prisma/orm-postgres/contract-builder'
import postgres from '@prisma/orm-postgres/runtime'
import pg from 'pg'
import { expect, onTestFinished, test } from 'vitest'
import { checkReads } from '../../test/checkReads.js'
import { servedPGlite } from '../../test/pglite.js'
import { livePrisma } from './postgres.js'

const contract = defineContract(
  { requiredCapabilities: [...postgres17, ...postgresDriver] },
  ({ field, model, type, rel }) => ({
    models: {
      List: model('List', {
        fields: { id: field.column(type.Int()).id() },
        relations: { todos: rel.hasMany('Todo', { by: 'listId' }) },
      }).sql({ table: 'lists' }),
      Todo: model('Todo', {
        fields: {
          id: field.column(type.Int()).id(),
          listId: field.column(type.Int()),
          text: field.column(type.String()),
        },
        relations: { list: rel.belongsTo('List', { from: 'listId', to: 'id' }) },
      }).sql({ table: 'todos' }),
    },
  }),
)

test('on Postgres', async () => {
  const { url, stop } = await servedPGlite(`
    CREATE TABLE lists (id integer PRIMARY KEY);
    CREATE TABLE todos (id integer PRIMARY KEY, "listId" integer NOT NULL REFERENCES lists (id), text text NOT NULL);
    INSERT INTO lists VALUES (1), (2);
    INSERT INTO todos VALUES (1, 1, 'dishes'), (2, 2, 'mail');`)
  const pool = new pg.Pool({ connectionString: url, max: 1 })
  onTestFinished(async () => {
    await pool.end()
    await stop()
  })
  const db = livePrisma(postgres({ contract, pg: pool, verifyContractSignature: false }), pool)
  const { List, Todo } = db.orm.public
  const ofList = Todo.where({ listId: 1 }).orderBy((todo) => todo.id.desc())
  const texts = db.sql.public.todos
    .select('text')
    .where((todo, fns) => fns.eq(todo.listId, 1))
    .build()
  const count = await db.prepare({ listId: 'pg/int4@1' }, ({ listId }) =>
    Todo.where((todo) => todo.listId.eq(listId)).prepared.aggregate((todos) => ({ count: todos.count() })),
  )
  expect(await { ...count }.query(db.runtime(), { listId: 1 })).toEqual({ count: 1 })
  const dishes = { id: 1, listId: 1, text: 'dishes' }
  await checkReads(
    {
      live: [() => ofList.live(), [dishes]],
      first: [() => ofList.live.first(), dishes],
      'first with a filter': [() => ofList.live.first({ listId: 1 }), dishes],
      firstOrThrow: [() => List.include('todos').live.firstOrThrow({ id: 1 }), { id: 1, todos: [dishes] }],
      aggregate: [() => ofList.live.aggregate((todos) => ({ count: todos.count() })), { count: 1 }],
      groupBy: [
        () =>
          Todo.where({ listId: 1 })
            .groupBy('listId')
            .live.aggregate((todos) => ({ count: todos.count() })),
        [{ listId: 1, count: 1 }],
      ],
      query: [() => db.query(texts).live(), [{ text: 'dishes' }]],
      'query in a transaction': [() => db.transaction((tx) => tx.query(texts).live()), [{ text: 'dishes' }]],
      'prepared statement': [() => count.live(db.runtime(), { listId: 1 }), { count: 1 }],
    },
    (id, listId) => Todo.create({ id, listId, text: 'new' }),
  )
})
