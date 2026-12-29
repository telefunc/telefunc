export { REVIEWS_SEED, roles, SCHEMA, seed, USERS }

import { CODES, REFS } from './spellings.ts'

const USERS = 6

/** The same tables for every ORM; each run starts from them. */
const SCHEMA = `
drop table if exists tags, todos, users, deleted_todos, notes, tag_log, note_log, events, event_log, counters, settled,
  resets, measures, gauges, chained, brands, products, metrics, reviews, seats cascade;
drop sequence if exists tickets;
drop schema if exists tenant cascade;
drop function if exists log_deleted_todo, log_tag, tag_added, log_note, note_bumped, next_event, settle_event,
  event_inserted, empty_event_log, settle_reset, stamp, reset_stamped, label_of, tag_count, settle_stably, measure_set,
  seat_emptied;
drop aggregate if exists product(numeric);
drop domain if exists todo_code, base_code;
-- A todo's code is a domain over a domain over char(4), which pads its values.
create domain base_code as char(4);
create domain todo_code as base_code;
create table users (id serial primary key, name text not null, team int not null);
create table todos (
  id serial primary key,
  user_id int not null references users (id) on delete cascade,
  text text not null,
  done boolean not null default false,
  priority int not null default 0,
  amount numeric(12, 2) not null default 0,
  updated_at timestamptz not null default now(),
  ref uuid not null default '${REFS[0]}',
  code todo_code not null default '${CODES[0]}'
);
create table tags (id serial primary key, todo_id int not null references todos (id) on delete cascade, name text not null);
create view open_todos as select id, user_id, priority from todos where not done;
-- Written by a trigger, also when a user's deletion cascades to their todos.
create table deleted_todos (id serial primary key, user_id int not null, todo_id int not null);
create function log_deleted_todo() returns trigger language plpgsql as $$
begin
  insert into deleted_todos (user_id, todo_id) values (old.user_id, old.id);
  return old;
end $$;
create trigger todos_deleted after delete on todos for each row execute function log_deleted_todo();
-- One name in two schemas: which table an unqualified \`notes\` means depends on the session's search_path.
create schema tenant;
create table notes (id int primary key, n int not null default 0);
create table tenant.notes (id int primary key, n int not null default 0);
insert into notes (id) select generate_series(1, 5);
insert into tenant.notes (id) select generate_series(1, 5);
-- Written by a function a trigger calls.
create table tag_log (id serial primary key, todo_id int not null);
create function log_tag(todo int) returns void language sql as $$ insert into tag_log (todo_id) values (todo) $$;
create function tag_added() returns trigger language plpgsql as $$
begin
  perform log_tag(new.todo_id);
  return new;
end $$;
create trigger tags_added after insert on tags for each row execute function tag_added();
-- Written by SQL a function a trigger calls builds at run time.
create table note_log (id serial primary key, note int not null);
create function log_note(note int) returns void language plpgsql as $$
begin
  execute format('insert into note_log (note) values (%s)', note);
end $$;
create function note_bumped() returns trigger language plpgsql as $$
begin
  perform log_note(new.id);
  return new;
end $$;
create trigger notes_bumped after update on tenant.notes for each row execute function note_bumped();
-- A write to \`events\` runs code that writes other tables: a rule, a column default calling a function, and a
-- deferred constraint trigger calling one. A trigger empties \`event_log\` on each write to \`resets\`.
create table counters (id int primary key, n int not null);
insert into counters values (1, 0), (2, 0);
create table settled (id int primary key, n int not null);
insert into settled values (1, 0);
create table event_log (id serial primary key, kind text not null);
create function next_event() returns int language sql as $$ update counters set n = n + 1 where id = 1 returning n $$;
create table events (id serial primary key, kind text not null, seq int not null default next_event());
create rule events_logged as on insert to events do also insert into event_log (kind) values (new.kind);
create function settle_event() returns void language sql as $$ update settled set n = n + 1 $$;
create function event_inserted() returns trigger language plpgsql as $$
begin
  perform settle_event();
  return new;
end $$;
create constraint trigger events_settled after insert on events deferrable initially deferred
  for each row execute function event_inserted();
create table resets (id serial primary key);
create function empty_event_log() returns trigger language plpgsql as $$
begin
  truncate event_log;
  return null;
end $$;
create trigger resets_emptied after insert on resets for each statement execute function empty_event_log();
-- No catalog can name what \`TRUNCATE\` inside a trigger writes: a write to \`resets\` reads its transaction's
-- locks, once its deferred trigger wrote \`settled\`.
create function settle_reset() returns trigger language plpgsql as $$
begin
  perform settle_event();
  return null;
end $$;
create constraint trigger resets_settled after insert on resets deferrable initially deferred
  for each row execute function settle_reset();
-- A STABLE function whose default argument writes \`counters\`: the caller evaluates it. A trigger on \`resets\` calls
-- it, and so does a read.
create function stamp(n int default next_event()) returns int language sql stable as $$ select n $$;
-- An aggregate of the app's: a read calling one is an aggregate read, as with a built-in one.
create aggregate product(numeric) (sfunc = numeric_mul, stype = numeric, initcond = '1');
create function reset_stamped() returns trigger language plpgsql as $$
begin
  perform stamp();
  return null;
end $$;
create trigger resets_stamped after insert on resets for each statement execute function reset_stamped();
-- Written only after a \`COMMIT AND CHAIN\`.
create table chained (id int primary key, n int not null);
insert into chained values (1, 0);
-- Each read of the next ticket takes one: identical reads of it never share a run.
create sequence tickets;
-- One row per parameter of \`METRICS\`: a read with one of them can't share a run with a read with another.
create table metrics (id int primary key, metric float8);
insert into metrics values (1, 'NaN'), (2, null), (3, 'Infinity'), (4, '-Infinity');
-- A product references its brand by a slug the brand's name generates: renaming the brand moves its products.
create table brands (id int primary key, name text not null, slug text generated always as (lower(name)) stored unique);
create table products (id int primary key, brand text references brands (slug) on update cascade);
insert into brands (id, name) values (1, 'Acme'), (2, 'Globex'), (3, 'Initech');
insert into products values (1, lower('Acme')), (2, lower('Acme')), (3, lower('Globex')), (4, lower('Initech'));
-- A STABLE helper a live read calls: the read stays a read.
create function label_of(t text) returns text language sql stable as $$ select upper(t) $$;
-- One that reads another table than the read names.
create function tag_count(todo int) returns int language sql stable as $$ select count(*)::int from tags where todo_id = todo $$;
-- Whole numbers past a float8's precision: compared with a float8, they compare as float8s, rounded.
create table measures (id int primary key, value numeric not null);
insert into measures values (1, 9007199254740992), (2, 9007199254740994);
-- A STABLE function whose body calls a writing one: a trigger on \`measures\` calls it, and writes \`settled\`.
create function settle_stably() returns void language sql stable as $$ select settle_event() $$;
create function measure_set() returns trigger language plpgsql as $$
begin
  perform settle_stably();
  return null;
end $$;
create trigger measures_set after update on measures for each statement execute function measure_set();
-- The same values without a trigger: a write changes its rows only, so a read compared as another type is matched.
create table gauges (id int primary key, value numeric not null);
insert into gauges values (1, 9007199254740992), (2, 9007199254740994);
-- Deleting a user empties either key of a review, or both, and changes the column generated from one.
create table reviews (
  id serial primary key,
  author int references users (id) on delete set null,
  reviewer int references users (id) on delete set null,
  signed boolean generated always as (author is not null) stored,
  title text not null
);
-- A trigger changes another column of a seat whose user is deleted.
create table seats (id serial primary key, user_id int references users (id) on delete set null, state text not null default 'taken');
create function seat_emptied() returns trigger language plpgsql as $$
begin
  if new.user_id is null then new.state := 'empty'; end if;
  return new;
end $$;
create trigger seats_emptied before update on seats for each row execute function seat_emptied();
`

/** Both lanes' first reviews and seats, once their users are in. */
const REVIEWS_SEED = `insert into reviews (author, reviewer, title) values (1, 1, 'I1'), (2, 2, 'i2'), (3, 3, 'ı3'), (4, 5, 'İ4');
insert into seats (user_id) values (1), (2), (3);`

/** Roles of `ROLES=1` runs, which a write switches to for its transaction: `live_restricted` may write `todos` but not
 *  read it all, so a widened `RETURNING` would be refused; row level security shows `live_tenant` the todos of users 1
 *  to 3 only, so a widened `RETURNING` would make it insert or change fewer rows. A server's roles are shared by its
 *  databases: created once, never dropped (`server`); a fresh PGlite has none. */
function roles(server: boolean): string {
  const create = (role: string) =>
    server
      ? `do $$ begin create role ${role}; exception when duplicate_object then null; end $$;`
      : `create role ${role};`
  return `
${create('live_restricted')}
grant insert (user_id, text), select (id) on todos to live_restricted;
grant usage on sequence todos_id_seq to live_restricted;
${create('live_tenant')}
grant select, insert, update, delete on todos to live_tenant;
grant usage on sequence todos_id_seq to live_tenant;
alter table todos enable row level security;
create policy tenant_reads on todos for select using (user_id <= 3);
create policy tenant_inserts on todos for insert with check (true);
create policy tenant_updates on todos for update using (true) with check (true);
create policy tenant_deletes on todos for delete using (true);
`
}

function seed(random: () => number): string {
  const users = Array.from({ length: USERS }, (_, i) => `('user ${i + 1}', ${(i % 3) + 1})`)
  const todos = Array.from({ length: 40 }, (_, i) => {
    const user = 1 + Math.floor(random() * USERS)
    const text = `${'abc'[i % 3]}${i}`
    const at = `'2026-11-10 08:00:00+00'::timestamptz + interval '${Math.floor(random() * 1000)} seconds'`
    const ref = REFS[Math.floor(random() * REFS.length)]
    const code = CODES[Math.floor(random() * CODES.length)]
    return `(${user}, '${text}', ${random() < 0.4}, ${Math.floor(random() * 5)}, ${(random() * 100).toFixed(2)}, ${at}, '${ref}', '${code}')`
  })
  const tags = Array.from({ length: 20 }, (_, i) => `(${1 + Math.floor(random() * 40)}, 'tag ${i % 4}')`)
  return `${SCHEMA}
insert into users (name, team) values ${users.join(', ')};
insert into todos (user_id, text, done, priority, amount, updated_at, ref, code) values ${todos.join(', ')};
insert into tags (todo_id, name) values ${tags.join(', ')};
${REVIEWS_SEED}`
}
