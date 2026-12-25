export { rawReads, RAW_READS, POSTGRES_RAW_READS, SQLITE_RAW_READS, insertOrphanTag, insertTaggedUser }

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
  // The value an `IN` tests is a query of its own, and so is a value of a `VALUES` list.
  topPriorityDone: (sql) =>
    sql`select id from users where (select max(priority) from todos where todos.user_id = users.id)
      in (select priority from todos where done) order by id`,
  lastDoneUser: (sql) => sql`select id from users where id in (values ((select max(user_id) from todos where done)))`,
  // A user with no todo: a row of the outer join's nullable side the filter needs absent.
  usersWithoutTodos: (sql) =>
    sql`select users.id from users left join todos on todos.user_id = users.id where todos.id is null order by users.id`,
  // Equal values of a `DISTINCT` column may be told apart by their text (`1.10` and `1.1`).
  distinctPriorities: (sql) => sql`select distinct priority from todos order by priority`,
  distinctAmounts: (sql) => sql`select distinct amount from todos order by amount`,
  // `3` is the star's third column, `team`.
  firstByTeam: (sql) => sql`select *, id as k from users order by 3, id limit 2`,
  // Empty until a tag on a todo no user's id is, then a user of that id, come (`insertOrphanTag`, `insertTaggedUser`):
  // the user is the first row joining the tag.
  taggedNewUsers: (sql) =>
    sql`select users.id, tags.id as tag from users join tags on tags.todo_id = users.id where tags.todo_id = 1000000
      order by users.id, tags.id`,
  // A todo before the page may have the priority of its first row.
  priorityPage: (sql) => sql`select priority from todos order by priority limit 3 offset 3`,
  // What the groups show or sort by besides `max(id)` changes while `max(id)` stays.
  groupTotals: (sql) =>
    sql`select priority, max(id) as top, sum(user_id) as total from todos where priority >= 0
      group by priority order by priority`,
  groupsBySum: (sql) =>
    sql`select priority, max(id) as top from todos where priority >= 0 group by priority
      order by sum(user_id), priority`,
  namedMaxTeam: (sql) => sql`select id, name, max(team) as top from users where id > 0 group by id order by id`,
  priorityOther: (sql, { user, low }) =>
    sql`select id, priority is distinct from ${low} as other from todos where user_id = ${user} order by id`,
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

/** Reads in SQLite's SQL only: `due` holds `NULL`s, `nick` ignores case. */
const SQLITE_RAW_READS: Record<string, RawRead> = {
  // Nicks equal but for their case are one group, shown as one of them.
  nickGroups: (sql) => sql`select nick from users where id > 0 group by nick order by max(id)`,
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

/** In Postgres's SQL: a todo with an id neither sequence reaches, so no user has it, and a tag on it; a new user owns it,
 *  as a racing delete may have left none. `insertTaggedUser()` then inserts a user with that id. */
function insertOrphanTag<Query>(sql: Tag<Query>, text: string): Query {
  return sql`with owner as (insert into users (name, team) values (${text}, 1) returning id), todo as (insert into todos (id, user_id, text) select 1000000, id, ${text} from owner returning id) insert into tags (todo_id, name) select id, ${text} from todo`
}

/** In Postgres's SQL: a user with the id some tags' `todo_id` holds, which joins them as it's inserted. */
function insertTaggedUser<Query>(sql: Tag<Query>, text: string): Query {
  return sql`insert into users (id, name, team) select g.todo_id, ${text}, 1 from tags g where not exists (select 1 from users u where u.id = g.todo_id) order by g.todo_id desc limit 1`
}
