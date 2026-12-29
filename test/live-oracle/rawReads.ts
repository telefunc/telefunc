export { raw, RAW_READS, RAW_WRITES, insertOrphanTag, insertTaggedUser }
export { POSTGRES_RAW_READS, POSTGRES_RAW_WRITES, SQLITE_RAW_READS, SQLITE_RAW_WRITES }

import type { ReadArgs, WriteArgs } from './orms/types.ts'
import { METRICS } from './spellings.ts'
import { NICKS } from './sqliteSchema.ts'

/** An ORM's `sql` template tag: Drizzle's and Kysely's take the same template. */
type Tag<Query> = (strings: TemplateStringsArray, ...values: any[]) => Query
type Raw<Args> = Record<string, <Query>(sql: Tag<Query>, args: Args) => Query>

/** Reads written in SQL, the same through any ORM, of the tables both lanes have. */
const RAW_READS: Raw<ReadArgs> = {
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
  // A subquery without a table: a row past the page enters as its priority becomes one of the listed.
  priorityInValues: (sql, { user, low, high }) =>
    sql`select id, priority from todos where user_id <= ${user} and priority in (values (${low} + 0), (${high} + 0))
      order by id limit 3`,
  // A `WITH` query and a view, each read as its table by the names it gives the columns.
  openByText: (sql, { user }) =>
    sql`with open as (select id as todo, user_id as owner, text from todos where not done)
      select todo, text from open where owner = ${user} order by lower(text), todo limit 4`,
  topOpenPriority: (sql) => sql`select user_id, max(priority) as top from open_todos group by user_id order by user_id`,
  // Values and an order the matcher computes.
  weighted: (sql, { low }) =>
    sql`select id from todos where case when done then priority else priority + 1 end > ${low}
      and coalesce(nullif(text, ''), '-') <> '-' order by priority * 2 - user_id, id limit 5`,
  usersWithoutHigh: (sql, { high }) =>
    sql`select users.id, users.name from users left join todos on todos.user_id = users.id and todos.priority >= ${high}
      where todos.user_id is null order by users.name desc, users.id`,
  reviewsOf: (sql, { user }) => sql`select id from reviews where author = ${user} or reviewer = ${user} order by id`,
  // A user who wrote and reviewed it empties both keys at once.
  abandoned: (sql) => sql`select id from reviews where author is null and reviewer is null order by id`,
  unsigned: (sql) => sql`select id from reviews where not signed order by id`,
  emptySeats: (sql) => sql`select id from seats where state = 'empty' order by id`,
}

/** Writes written in SQL, the same through any ORM, of the tables both lanes have. */
const RAW_WRITES: Raw<WriteArgs> = {
  addReview: (sql, { user, otherUser, value }) =>
    sql`insert into reviews (author, reviewer, title) values (${user}, ${otherUser}, ${titleOf(value)})`,
  retitleReview: (sql, { value }) => sql`update reviews set title = ${titleOf(value)} where id = ${1 + (value % 6)}`,
  takeSeat: (sql, { user, value }) =>
    sql`update seats set user_id = ${user}, state = 'taken' where id = ${1 + (value % 3)}`,
}

/** Starts with one of the letters whose case a Turkish locale pairs its own way: `i` with `İ`, `ı` with `I`. */
function titleOf(value: number): string {
  return `${'iIıİ'[value % 4]}${value}`
}

/** Reads in Postgres's SQL only. */
const POSTGRES_RAW_READS: Raw<ReadArgs> = {
  prioritySymmetric: (sql, { low, high }) =>
    sql`select id from todos where priority between symmetric ${high} and ${low} order by id`,
  priorityArray: (sql, { low, high }) =>
    sql`select id from todos where priority = any(array[${low}::int, ${high}::int]) order by id`,
  sampled: (sql, { user }) =>
    sql`select id from todos tablesample bernoulli (100) repeatable (0) where user_id = ${user} order by id`,
  usersAnyPriority: (sql, { high }) =>
    sql`select id from users where id = any (select user_id from todos where priority = ${high}) order by id`,
  tagLog: (sql, { low, high }) =>
    sql`select todo_id from tag_log where todo_id between ${low * 8} and ${high * 8 + 7} order by id`,
  noteLog: (sql) => sql`select note, count(*)::int as n from note_log group by note order by note`,
  publicNotes: (sql) => sql`select id, n from public.notes order by id`,
  tenantNotes: (sql) => sql`select id, n from tenant.notes order by id`,
  eventLog: (sql) => sql`select kind, count(*)::int as n from event_log group by kind order by kind`,
  counters: (sql) => sql`select id, n from counters order by id`,
  settled: (sql) => sql`select n from settled`,
  chained: (sql) => sql`select n from chained`,
  metricIs: (sql, { low }) => sql`select id from metrics where metric is not distinct from ${METRICS[low]}::float8`,
  products: (sql) => sql`select id, brand from products order by id`,
  ticket: (sql) => sql`select nextval('tickets') as n`,
  measuresAtFloat: (sql) => sql`select id from measures where value = ${String(2 ** 53)}::float8 order by id`,
  measuresOffFloat: (sql) => sql`select id from measures where value <> ${String(2 ** 53)}::float8 order by id`,
  gaugesAtFloat: (sql) => sql`select id from gauges where value = ${String(2 ** 53)}::float8 order by id`,
  gaugesOffFloat: (sql) => sql`select id from gauges where value <> ${String(2 ** 53)}::float8 order by id`,
  // Which titles match, and their order, depend on the database's locale.
  titleIlike: (sql) => sql`select id from reviews where title ilike 'i%' order by id`,
  titleNotIlike: (sql) => sql`select id from reviews where title not ilike 'I%' order by id`,
  firstTitles: (sql) => sql`select id, title from reviews order by lower(title), id limit 3`,
}

/** Writes in Postgres's SQL. */
const POSTGRES_RAW_WRITES: Raw<WriteArgs> = {
  rawBump: (sql, { user }) => sql`update todos set priority = priority + 1 where user_id = ${user}`,
  // 2^53, 2^53 + 1 or 2^53 + 2: the first two are one float8.
  setMeasure: (sql, { value }) =>
    sql`update measures set value = ${String(2 ** 53)}::numeric + ${value % 3} where id = ${(value % 2) + 1}`,
  setGauge: (sql, { value }) =>
    sql`update gauges set value = ${String(2 ** 53)}::numeric + ${value % 3} where id = ${(value % 2) + 1}`,
  bumpNote: (sql, { value }) => sql`update notes set n = n + 1 where id = ${1 + (value % 5)}`,
  addEvent: (sql, { text }) => sql`insert into events (kind) values (${text.slice(0, 1)})`,
  resetEvents: (sql) => sql`insert into resets default values`,
  // `settle_stably()` is `STABLE`, and calls a function writing `settled`.
  stampRead: (sql) => sql`select stamp(), settle_stably()`,
  // The brand's slug follows its name, and its products' references the slug.
  renameBrand: (sql, { text, value }) =>
    sql`update brands set name = ${`${text.slice(0, 3)}${value % 4}`} where id = ${1 + (value % 3)}`,
}

/** Reads in SQLite's SQL only: `due` holds `NULL`s, `nick` ignores case. */
const SQLITE_RAW_READS: Raw<ReadArgs> = {
  // Nicks equal but for their case are one group, shown as one of them.
  nickGroups: (sql) => sql`select nick from users where id > 0 group by nick order by max(id)`,
  dueDistinct: (sql, { low }) => sql`select id from todos where due is distinct from ${low} order by id`,
  badges: (sql) => sql`select id, nickname from badges order by id`,
  badgesOf: (sql, { low }) => sql`select id from badges where nickname = ${NICKS[low]} order by id`,
}

/** Writes in SQLite's SQL only. A nickname written in another case is the same one. */
const SQLITE_RAW_WRITES: Raw<WriteArgs> = {
  addNickname: (sql, { value }) => sql`insert or ignore into nicknames values (${nickOf(value)})`,
  addBadge: (sql, { value }) => sql`insert into badges (nickname) values (${nickOf(value)})`,
  deleteNickname: (sql, { value }) => sql`delete from nicknames where name = ${nickOf(value)}`,
  renameNickname: (sql, { value }) =>
    sql`update or ignore nicknames set name = ${nickOf(value + 1)} where name = ${nickOf(value)}`,
}

function nickOf(value: number): string | undefined {
  return NICKS[value % NICKS.length]
}

/** `statements` as an `OrmDriver`'s reads or writes, each run by `run`. */
function raw<Query, Args>(
  statements: Raw<Args>,
  sql: Tag<Query>,
  run: (query: Query) => Promise<unknown>,
): Record<string, (args: Args) => Promise<unknown>> {
  const driverStatements: Record<string, (args: Args) => Promise<unknown>> = {}
  for (const [name, statement] of Object.entries(statements))
    driverStatements[name] = (args) => run(statement(sql, args))
  return driverStatements
}

/** In Postgres's SQL: a todo with an id neither sequence reaches, so no user has it, and a tag on it; a new user owns it,
 *  as a racing delete may have left none. `insertTaggedUser()` then inserts a user with that id. */
function insertOrphanTag<Query>(sql: Tag<Query>, text: string): Query {
  return sql`with owner as (insert into users (name, team) values (${text}, 1) returning id), todo as (insert into todos (id, user_id, text) select 1000000, id, ${text} from owner returning id) insert into tags (todo_id, name) select id, ${text} from todo`
}

/** A user with the id some tags' `todo_id` holds, which joins them as it's inserted. */
function insertTaggedUser<Query>(sql: Tag<Query>, text: string): Query {
  return sql`insert into users (id, name, team) select g.todo_id, ${text}, 1 from tags g where not exists (select 1 from users u where u.id = g.todo_id) order by g.todo_id desc limit 1`
}
