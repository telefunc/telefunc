export { createDrizzle }

import {
  and,
  asc,
  between,
  count,
  countDistinct,
  desc,
  eq,
  exists,
  gt,
  inArray,
  isNull,
  like,
  lt,
  max,
  not,
  notIlike,
  relations,
  sql,
  sum,
  TransactionRollbackError,
} from 'drizzle-orm'
import { PGlite } from '@electric-sql/pglite'
import { drizzle as drizzlePg } from 'drizzle-orm/node-postgres'
import {
  boolean,
  char,
  except,
  integer,
  numeric,
  pgTable,
  serial,
  text,
  timestamp,
  union,
  uuid,
} from 'drizzle-orm/pg-core'
import { drizzle as drizzlePglite } from 'drizzle-orm/pglite'
import { drizzle as drizzlePostgresJs } from 'drizzle-orm/postgres-js'
import pg from 'pg'
import type { Sql } from 'postgres'
import { liveDrizzle } from '@telefunc/live/drizzle/postgres'
import type { BroadcastTransport } from 'telefunc'
import { POSTGRES_RAW_READS, RAW_READS, rawReads } from '../rawReads.ts'
import { arrayOf, CODES, COLUMN_TYPES, METRICS, REFS, spelledPair, type Spelling } from '../spellings.ts'
import { cursorRead } from './cursorRead.ts'
import { EVENT_TAG, eventQuery } from './eventQuery.ts'
import { exclaim } from './exclaim.ts'
import { rolledBack } from './rollBack.ts'
import type { OrmDriver } from './types.ts'

/** Drizzle's `tx.rollback()` throws it. */
const isRollback = (err: unknown) => err instanceof TransactionRollbackError

const users = pgTable('users', {
  id: serial('id').primaryKey(),
  name: text('name').notNull(),
  team: integer('team').notNull(),
})
const todos = pgTable('todos', {
  id: serial('id').primaryKey(),
  userId: integer('user_id').notNull(),
  text: text('text').notNull(),
  done: boolean('done').notNull(),
  priority: integer('priority').notNull(),
  amount: numeric('amount').notNull(),
  updatedAt: timestamp('updated_at', { withTimezone: true }).notNull(),
  ref: uuid('ref').notNull(),
  code: char('code', { length: 4 }).notNull(),
})
const tags = pgTable('tags', {
  id: serial('id').primaryKey(),
  todoId: integer('todo_id').notNull(),
  name: text('name').notNull(),
})
const deletedTodos = pgTable('deleted_todos', {
  id: serial('id').primaryKey(),
  userId: integer('user_id').notNull(),
  todoId: integer('todo_id').notNull(),
})
const usersRelations = relations(users, ({ many }) => ({ todos: many(todos) }))
const todosRelations = relations(todos, ({ one }) => ({
  user: one(users, { fields: [todos.userId], references: [users.id] }),
}))
const schema = { users, todos, tags, usersRelations, todosRelations }

/** The Drizzle database of `client`, through its driver. */
function connect(client: pg.Pool | PGlite | Sql) {
  if (client instanceof pg.Pool) return drizzlePg({ client, schema })
  if (client instanceof PGlite) return drizzlePglite({ client, schema })
  return drizzlePostgresJs({ client, schema })
}

function createDrizzle(
  client: pg.Pool | PGlite | Sql,
  kind: 'pg' | 'pglite' | 'postgres-js',
  transport?: BroadcastTransport,
): OrmDriver {
  const db = liveDrizzle(connect(client), { transport }) as any
  // Several statements in one text: PGlite runs them through `exec()` only, its `query()` prepares one.
  const several = (text: string) => (kind === 'pglite' ? db.$client.exec(text) : db.execute(sql.raw(text)))
  return {
    reads: {
      byUser: ({ user }) => db.select().from(todos).where(eq(todos.userId, user)).orderBy(todos.id),
      deletedTodos: ({ user }) =>
        db
          .select({ todoId: deletedTodos.todoId })
          .from(deletedTodos)
          .where(eq(deletedTodos.userId, user))
          .orderBy(deletedTodos.todoId),
      recent: ({ user }) =>
        db.select().from(todos).where(eq(todos.userId, user)).orderBy(desc(todos.updatedAt), desc(todos.id)).limit(3),
      priorityTies: ({ user }) =>
        db
          .select({ id: todos.id, priority: todos.priority })
          .from(todos)
          .where(eq(todos.userId, user))
          .orderBy(desc(todos.priority))
          .limit(2),
      // `LIMIT NULL` is no limit, and a computed one's value isn't known: a page neither is known to be full.
      limitNull: () => db.execute(sql`select id, text from todos order by id limit ${null}`).then(rowsOf),
      limitSum: () => db.execute(sql`select id, text from todos order by id limit 500 + 0`).then(rowsOf),
      // Aggregates are the catalog's (`pg_proc.prokind = 'a'`): built-in ones of every kind, and the app's own.
      otherAggregates: ({ user }) =>
        db
          .execute(
            sql`select bit_xor(priority) as x, stddev_samp(amount) as s, product(amount) as p from todos where user_id = ${user}`,
          )
          .then(rowsOf),
      firstTexts: () =>
        db.select({ id: todos.id, text: todos.text }).from(todos).orderBy(todos.text, todos.id).limit(3),
      textsBelow: () =>
        db.select({ id: todos.id, text: todos.text }).from(todos).where(lt(todos.text, 'B')).orderBy(todos.id),
      openPage: () =>
        db
          .select({ id: todos.id, text: todos.text })
          .from(todos)
          .where(eq(todos.done, false))
          .orderBy(todos.id)
          .limit(5)
          .offset(3),
      teamJoin: ({ team }) =>
        db
          .select({ id: todos.id, text: todos.text, name: users.name })
          .from(todos)
          .innerJoin(users, eq(users.id, todos.userId))
          .where(eq(users.team, team))
          .orderBy(todos.id),
      userWithTodos: ({ user }) =>
        db.query.users.findMany({ where: eq(users.id, user), with: { todos: { orderBy: asc(todos.id) } } }),
      countByDone: ({ user }) =>
        db
          .select({ done: todos.done, n: count() })
          .from(todos)
          .where(eq(todos.userId, user))
          .groupBy(todos.done)
          .orderBy(todos.done),
      likeIn: ({ user, user2 }) =>
        db
          .select()
          .from(todos)
          .where(and(inArray(todos.userId, [user, user2]), like(todos.text, 'a%')))
          .orderBy(todos.id),
      // A pattern sees a `char(4)` value padded with spaces: 'ab' is 'ab  '.
      codeLike: () => db.select({ id: todos.id }).from(todos).where(like(todos.code, 'ab__')).orderBy(todos.id),
      codeNotIlike: () => db.select({ id: todos.id }).from(todos).where(notIlike(todos.code, 'X')).orderBy(todos.id),
      sumAmount: ({ user }) =>
        db
          .select({ total: sum(todos.amount) })
          .from(todos)
          .where(eq(todos.userId, user)),
      busyUsers: () =>
        db
          .select({ userId: todos.userId, n: count() })
          .from(todos)
          .groupBy(todos.userId)
          .having(gt(count(), 7))
          .orderBy(todos.userId),
      topPriority: () =>
        db
          .select({ userId: todos.userId, top: max(todos.priority) })
          .from(todos)
          .groupBy(todos.userId)
          .orderBy(todos.userId),
      priorityKinds: ({ user }) =>
        db
          .select({ kinds: countDistinct(todos.priority) })
          .from(todos)
          .where(eq(todos.userId, user)),
      todosOrTagged: ({ user }) =>
        union(
          db.select({ id: todos.id }).from(todos).where(eq(todos.userId, user)),
          db.select({ id: tags.todoId }).from(tags).where(eq(tags.name, 'tag 1')),
        ).orderBy(sql`1`),
      untagged: ({ user }) =>
        except(
          db.select({ id: todos.id }).from(todos).where(eq(todos.userId, user)),
          db.select({ id: tags.todoId }).from(tags),
        ).orderBy(sql`1`),
      distinctUsers: () =>
        db.selectDistinct({ userId: todos.userId }).from(todos).where(eq(todos.done, true)).orderBy(todos.userId),
      usersWithOpen: () =>
        db
          .select({ id: users.id })
          .from(users)
          .where(
            exists(
              db
                .select({ one: sql`1` })
                .from(todos)
                .where(and(eq(todos.userId, users.id), not(todos.done))),
            ),
          )
          .orderBy(users.id),
      // `tags.todo_id` references `todos`, not `users`: a user just inserted may already have rows here.
      usersByTagTodo: () =>
        db
          .select({ id: users.id, tag: tags.id })
          .from(users)
          .innerJoin(tags, eq(tags.todoId, users.id))
          .orderBy(users.id, tags.id),
      usersWithTagTodo: () =>
        db
          .select({ id: users.id })
          .from(users)
          .where(exists(db.select({ one: sql`1` }).from(tags).where(eq(tags.todoId, users.id))))
          .orderBy(users.id),
      tagsOfUser: ({ user }) =>
        db
          .select({ id: tags.id, name: tags.name })
          .from(tags)
          .innerJoin(todos, eq(todos.id, tags.todoId))
          .where(eq(todos.userId, user))
          .orderBy(tags.id),
      priorityRange: ({ low, high }) =>
        db
          .select({ id: todos.id })
          .from(todos)
          .where(between(todos.priority, low, high))
          .orderBy(todos.id),
      leftJoinTags: ({ user }) =>
        db
          .select({ id: todos.id, tag: tags.name })
          .from(todos)
          .leftJoin(tags, eq(tags.todoId, todos.id))
          .where(eq(todos.userId, user))
          .orderBy(todos.id, tags.id),
      // The left join's side decides which todos are in the result: its rows aren't judged by the todos they join.
      untaggedTodos: ({ user }) =>
        db
          .select({ id: todos.id })
          .from(todos)
          .leftJoin(tags, eq(tags.todoId, todos.id))
          .where(and(eq(todos.userId, user), isNull(tags.id)))
          .orderBy(todos.id),
      todosTagged: ({ low }) =>
        db
          .select({ id: todos.id, tag: tags.id })
          .from(todos)
          .leftJoin(tags, eq(tags.todoId, todos.id))
          .where(eq(tags.name, `tag ${low}`))
          .orderBy(todos.id, tags.id),
      tagLog: ({ low, high }) =>
        db
          .execute(sql`select todo_id from tag_log where todo_id between ${low * 8} and ${high * 8 + 7} order by id`)
          .then(rowsOf),
      noteLog: () =>
        db.execute(sql`select note, count(*)::int as n from note_log group by note order by note`).then(rowsOf),
      publicNotes: () => db.execute(sql`select id, n from public.notes order by id`).then(rowsOf),
      tenantNotes: () => db.execute(sql`select id, n from tenant.notes order by id`).then(rowsOf),
      eventLog: () =>
        db.execute(sql`select kind, count(*)::int as n from event_log group by kind order by kind`).then(rowsOf),
      counters: () => db.execute(sql`select id, n from counters order by id`).then(rowsOf),
      chained: () => db.execute(sql`select n from chained`).then(rowsOf),
      ...rawReads(RAW_READS, sql, (query) => db.execute(query).then(rowsOf)),
      ...rawReads(POSTGRES_RAW_READS, sql, (query) => db.execute(query).then(rowsOf)),
      exclaimed: ({ user }) =>
        db.execute(sql`select id, text from todos where user_id = ${user} order by id`).then(rowsOf).then(exclaim),
      metricIs: ({ low }) =>
        db.execute(sql`select id from metrics where metric is not distinct from ${METRICS[low]}::float8`).then(rowsOf),
      products: () => db.execute(sql`select id, brand from products order by id`).then(rowsOf),
      ticket: () => db.execute(sql`select nextval('tickets') as n`).then(rowsOf),
      ...(client instanceof pg.Pool && {
        cursorTexts: ({ user }) =>
          cursorRead(client, 'select id, text from todos where user_id = $1 order by id', [user]),
      }),
      labelled: () =>
        db.select({ id: todos.id }).from(todos).where(sql`label_of(${todos.text}) like 'A%'`).orderBy(todos.id),
      tagCounts: ({ user }) =>
        db
          .select({ id: todos.id, n: sql<number>`tag_count(${todos.id})` })
          .from(todos)
          .where(eq(todos.userId, user))
          .orderBy(todos.id),
      measuresAtFloat: () =>
        db.execute(sql`select id from measures where value = ${String(2 ** 53)}::float8 order by id`).then(rowsOf),
      measuresOffFloat: () =>
        db.execute(sql`select id from measures where value <> ${String(2 ** 53)}::float8 order by id`).then(rowsOf),
      gaugesAtFloat: () =>
        db.execute(sql`select id from gauges where value = ${String(2 ** 53)}::float8 order by id`).then(rowsOf),
      gaugesOffFloat: () =>
        db.execute(sql`select id from gauges where value <> ${String(2 ** 53)}::float8 order by id`).then(rowsOf),
      settled: () => db.execute(sql`select n from settled`).then(rowsOf),
      spelled: ({ spellings }) => {
        const [a] = spelledPair(spellings)
        return db
          .select({ id: todos.id })
          .from(todos)
          .where(sql`${column(a)} = ${operand(a)}`)
          .orderBy(todos.id)
      },
      spelledIn: ({ spellings }) => {
        const [a, b] = spelledPair(spellings)
        return db
          .select({ id: todos.id })
          .from(todos)
          .where(sql`${column(a)} in (${operand(a)}, ${operand(b)})`)
          .orderBy(todos.id)
      },
      spelledAny: ({ spellings }) => {
        const [a] = spelledPair(spellings)
        return db
          .select({ id: todos.id })
          .from(todos)
          .where(sql`${column(a)} = any(${arrayOf(spellings)})`)
          .orderBy(todos.id)
      },
      // Lists cast to an array of the column's type, `NULL` lists, and Boolean tests that tell `NULL` from `FALSE`.
      listCast: ({ spellings, list }) => {
        const [a] = spelledPair(spellings)
        return db
          .select({ id: todos.id })
          .from(todos)
          .where(sql`${column(a)} = any(${list}${sql.raw(arrayType(a))})`)
          .orderBy(todos.id)
      },
      listIsNotFalse: ({ spellings, list }) => {
        const [a] = spelledPair(spellings)
        return db
          .select({ id: todos.id })
          .from(todos)
          .where(sql`(${column(a)} = any(${list})) is not false`)
          .orderBy(todos.id)
      },
      listAllIsNotTrue: ({ spellings, list }) => {
        const [a] = spelledPair(spellings)
        return db
          .select({ id: todos.id })
          .from(todos)
          .where(sql`(${column(a)} = all(${list}${sql.raw(arrayType(a))})) is not true`)
          .orderBy(todos.id)
      },
    },
    writes: {
      insertTodo: ({ user, value, text, date }) =>
        db.insert(todos).values({
          userId: user,
          text,
          done: value % 2 === 0,
          priority: value % 5,
          amount: String(value),
          updatedAt: date,
        }),
      updateText: ({ todo, text }) => db.update(todos).set({ text }).where(eq(todos.id, todo)),
      toggleDone: ({ todo }) =>
        db
          .update(todos)
          .set({ done: sql`not ${todos.done}` })
          .where(eq(todos.id, todo)),
      updatePriority: ({ todo, value, date }) =>
        db
          .update(todos)
          .set({ priority: value % 5, updatedAt: date })
          .where(eq(todos.id, todo)),
      moveTodo: ({ todo, otherUser }) =>
        db.update(todos).set({ userId: otherUser }).where(eq(todos.id, todo)).returning({ id: todos.id }),
      deleteTodo: ({ todo }) => db.delete(todos).where(eq(todos.id, todo)),
      insertTag: ({ todo, text }) => db.insert(tags).values({ todoId: todo, name: text }),
      deleteTag: ({ tag }) => db.delete(tags).where(eq(tags.id, tag)),
      renameUser: ({ user, text, value }) =>
        db
          .update(users)
          .set({ name: text, team: (value % 3) + 1 })
          .where(eq(users.id, user)),
      upsertTodo: ({ todo, user, text }) =>
        db
          .insert(todos)
          .values({ id: todo, userId: user, text, updatedAt: new Date() })
          .onConflictDoUpdate({ target: todos.id, set: { text } }),
      rawBump: ({ user }) => db.execute(sql`update todos set priority = priority + 1 where user_id = ${user}`),
      // 2^53, 2^53 + 1 or 2^53 + 2: the first two are one float8.
      setMeasure: ({ value }) =>
        db.execute(
          sql`update measures set value = ${String(2 ** 53)}::numeric + ${value % 3} where id = ${(value % 2) + 1}`,
        ),
      setGauge: ({ value }) =>
        db.execute(
          sql`update gauges set value = ${String(2 ** 53)}::numeric + ${value % 3} where id = ${(value % 2) + 1}`,
        ),
      // The update runs in the transaction `COMMIT AND CHAIN` starts: it's announced when that one commits. A refetch
      // in the pause would see the row as it was.
      chainCommit: () =>
        db.transaction(async (tx: any) => {
          await tx.execute(sql`commit and chain`)
          await tx.execute(sql`update chained set n = n + 1`)
          await new Promise((resolve) => setTimeout(resolve, 100))
        }),
      txCommit: ({ todo, user, text }) =>
        db.transaction(async (tx: any) => {
          await tx.insert(todos).values({ userId: user, text, updatedAt: new Date() })
          await tx.update(todos).set({ done: true }).where(eq(todos.id, todo))
        }),
      txRollback: ({ user, text }) =>
        db
          .transaction(async (tx: any) => {
            await tx.insert(todos).values({ userId: user, text, updatedAt: new Date() })
            tx.rollback()
          })
          .catch((err: unknown) => rolledBack(err, isRollback)),
      savepointRollback: ({ todo, user, text }) =>
        db.transaction(async (tx: any) => {
          await tx.update(todos).set({ text }).where(eq(todos.id, todo))
          await tx
            .transaction(async (inner: any) => {
              await inner.insert(todos).values({ userId: user, text: `${text}!`, updatedAt: new Date() })
              inner.rollback()
            })
            .catch((err: unknown) => rolledBack(err, isRollback))
        }),
      // A role that can't read `todos` whole: a write isn't widened, or the app's own write fails.
      restrictedInsert: ({ user, text }) =>
        db
          .transaction(async (tx: any) => {
            await tx.execute(sql`set local role live_restricted`)
            await tx.execute(sql`insert into todos (user_id, text) values (${user}, ${text})`)
          })
          .catch((err: unknown) => {
            throw new Error(`restricted insert refused: ${err}`, { cause: err })
          }),
      // As a tenant row level security shows some todos only: a todo it may not see is still inserted.
      tenantInsert: ({ user, text }) =>
        db
          .transaction(async (tx: any) => {
            await tx.execute(sql`set local role live_tenant`)
            await tx.execute(sql`insert into todos (user_id, text) values (${user}, ${text})`)
          })
          .catch((err: unknown) => {
            throw new Error(`tenant insert refused: ${err}`, { cause: err })
          }),
      // Every todo, those the tenant may not see included. The role is set by `set_config()`, which doesn't name it.
      tenantUpdate: ({ value }) =>
        db.transaction(async (tx: any) => {
          await tx.execute(sql`lock table todos in exclusive mode`)
          const [{ n }] = rowsOf(await tx.execute(sql`select count(*)::int as n from todos`))
          await tx.execute(sql`select set_config('role', ${'live_tenant'}, true)`)
          const changed = affectedRows(await tx.execute(sql`update todos set priority = ${value % 5}`))
          if (changed !== n) throw new Error(`tenant update changed ${changed} of ${n} todos`)
        }),
      // Its own `RETURNING` shows it only the todos it may see, widened or not.
      tenantUpdateReturning: ({ todo }) =>
        db.transaction(async (tx: any) => {
          await tx.execute(sql`set local role live_tenant`)
          await tx.execute(sql`update todos set done = not done where id = ${todo} returning id`)
        }),
      // The widened `RETURNING` must name the old row as the statement does. Refused, the app's own write fails.
      renamedOld: ({ todo }) =>
        db
          .execute(
            sql`update todos set priority = priority + 1 where id = ${todo} returning with (old as prev) prev.priority`,
          )
          .catch((err: unknown) => {
            throw new Error(`renamed old row refused: ${err}`)
          }),
      insertSelect: ({ user }) =>
        db.execute(
          sql`insert into tags (todo_id, name) select id, 'copied' from todos where user_id = ${user} order by id limit 1`,
        ),
      deleteUser: ({ user }) => db.delete(users).where(eq(users.id, user)),
      // Two statements in one text: sent as written.
      deleteUserRaw: ({ user }) => several(`delete from users where id = ${Number(user)}; select 1`),
      insertUser: ({ text, value }) => db.insert(users).values({ name: text, team: (value % 3) + 1 }),
      // A todo with an id neither sequence reaches, so no user has it, and a tag on it; a new user owns it, as a racing
      // delete may have left none. `insertTaggedUser` then inserts a user with that id.
      insertOrphanTag: ({ text }) =>
        db.execute(
          sql`with owner as (insert into users (name, team) values (${text}, 1) returning id), todo as (insert into todos (id, user_id, text) select 1000000, id, ${text} from owner returning id) insert into tags (todo_id, name) select id, ${text} from todo`,
        ),
      // A user with the id some tags' `todo_id` holds: it joins rows of `usersByTagTodo` as it's inserted.
      insertTaggedUser: ({ text }) =>
        db.execute(
          sql`insert into users (id, name, team) select g.todo_id, ${text}, 1 from tags g where not exists (select 1 from users u where u.id = g.todo_id) order by g.todo_id desc limit 1`,
        ),
      setPath: ({ value }) => db.execute(sql.raw(`set search_path to ${schemaOf(value)}, public`)),
      bumpNote: ({ value }) => db.execute(sql`update notes set n = n + 1 where id = ${1 + (value % 5)}`),
      addEvent: ({ text }) => db.execute(sql`insert into events (kind) values (${text.slice(0, 1)})`),
      eventInTx: ({ todo, text, value }) =>
        db.transaction(async (tx: any) => {
          await tx.execute(sql`insert into events (kind) values (${text.slice(0, 1)})`)
          await tx
            .update(todos)
            .set({ priority: value % 5 })
            .where(eq(todos.id, todo))
        }),
      resetEvents: () => db.execute(sql`insert into resets default values`),
      // `settle_stably()` is `STABLE`, and calls a function writing `settled`.
      stampRead: () => db.execute(sql`select stamp(), settle_stably()`),
      // The brand's slug follows its name, and its products' references the slug.
      renameBrand: ({ text, value }) =>
        db.execute(sql`update brands set name = ${`${text.slice(0, 3)}${value % 4}`} where id = ${1 + (value % 3)}`),
      // Per tenant, for its transaction only: the update names the table by that search_path.
      notesLocalPath: ({ value }) =>
        db.transaction(async (tx: any) => {
          await tx.execute(sql.raw(`set local search_path to ${schemaOf(value)}, public`))
          await tx.execute(sql`update notes set n = n + 1 where id = ${1 + (value % 5)}`)
        }),
      // One text: the update names the table by the search_path the statement before it sets.
      notesPath: ({ value }) =>
        several(
          `set search_path to ${schemaOf(value)}, public; update notes set n = n + 1 where id = ${1 + (value % 5)}`,
        ),
      ...(client instanceof pg.Pool && {
        eventTag: ({ todo, text }) => eventQuery(client, EVENT_TAG, [todo, text]),
      }),
      recode: ({ todo, value }) =>
        db
          .update(todos)
          .set({ code: CODES[value % CODES.length], ref: REFS[(value >> 2) % REFS.length] })
          .where(eq(todos.id, todo)),
    },
    liveRead: () => db.select().from(todos).where(eq(todos.userId, 1)).live(),
    async close() {},
  }
}

const column = ({ column }: Spelling) => sql.raw(`"todos"."${column}"`)

/** A spelling as a parameter or inline, followed by its cast. */
const operand = ({ value, cast, inline }: Spelling) =>
  inline ? sql.raw(`'${value.replace(/'/g, "''")}'${cast}`) : sql`${value}${sql.raw(cast)}`

const schemaOf = (value: number) => (value % 3 === 0 ? 'public' : 'tenant')

/** `db.execute()`'s rows: the result itself on postgres.js, its `rows` elsewhere. */
const rowsOf = (result: any) => result.rows ?? [...result]

/** How many rows `db.execute()` changed: `count` on postgres.js, `affectedRows` on PGlite, `rowCount` on pg. */
const affectedRows = (result: any): number => result.count ?? result.affectedRows ?? result.rowCount

const arrayType = ({ column }: Spelling) => `::${COLUMN_TYPES[column]}[]`
