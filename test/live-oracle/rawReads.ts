export { rawReads, RAW_READS, POSTGRES_RAW_READS, SQLITE_RAW_READS }

import type { ReadArgs } from './orms/types.ts'

/** An ORM's `sql` template tag: Drizzle's and Kysely's take the same template. */
type Tag<Query> = (strings: TemplateStringsArray, ...values: any[]) => Query
type RawRead = <Query>(sql: Tag<Query>, args: ReadArgs) => Query

/** Reads written in SQL, the same through any ORM, of the tables both lanes have. */
const RAW_READS: Record<string, RawRead> = {
  priorityNotDistinct: (sql, { low }) =>
    sql`select id from todos where priority is not distinct from ${low} order by id`,
  // Each side of the `OR` needs a row of both tables: a todo neither done nor of priority `high` is in no result.
  doneOrPriority: (sql, { team, high }) =>
    sql`select todos.id from todos join users on users.id = todos.user_id
      where (todos.done and users.team = ${team}) or (todos.priority = ${high} and users.team <> ${team}) order by todos.id`,
  usersInDone: (sql) => sql`select id from users where id in (select user_id from todos where done) order by id`,
  usersWithoutOpen: (sql) =>
    sql`select id from users where not exists (select 1 from todos where todos.user_id = users.id and not todos.done)
      order by id`,
  pulledUp: (sql, { user }) =>
    sql`select sub.id, sub.priority from (select id, user_id, priority from todos where done) as sub
      where sub.user_id = ${user} order by sub.id`,
  openTodos: (sql, { user }) => sql`select id, priority from open_todos where user_id = ${user} order by id`,
  heavyUsers: (sql, { high }) =>
    sql`select user_id from todos group by user_id having sum(priority) > ${high * 3} order by user_id`,
}

/** Reads in Postgres's SQL only. */
const POSTGRES_RAW_READS: Record<string, RawRead> = {
  prioritySymmetric: (sql, { low, high }) =>
    sql`select id from todos where priority between symmetric ${high} and ${low} order by id`,
  priorityArray: (sql, { low, high }) =>
    sql`select id from todos where priority = any(array[${low}::int, ${high}::int]) order by id`,
  sampled: (sql, { user }) =>
    sql`select id from todos tablesample bernoulli (100) repeatable (0) where user_id = ${user} order by id`,
  usersAnyPriority: (sql, { high }) =>
    sql`select id from users where id = any (select user_id from todos where priority = ${high}) order by id`,
}

/** Reads in SQLite's SQL only: `due` holds `NULL`s. */
const SQLITE_RAW_READS: Record<string, RawRead> = {
  dueDistinct: (sql, { low }) => sql`select id from todos where due is distinct from ${low} order by id`,
}

/** `reads` as an `OrmDriver`'s reads, each run by `run`. */
function rawReads<Query>(
  reads: Record<string, RawRead>,
  sql: Tag<Query>,
  run: (query: Query) => Promise<unknown>,
): Record<string, (args: ReadArgs) => Promise<unknown>> {
  const driverReads: Record<string, (args: ReadArgs) => Promise<unknown>> = {}
  for (const [name, read] of Object.entries(reads)) driverReads[name] = (args) => run(read(sql, args))
  return driverReads
}
