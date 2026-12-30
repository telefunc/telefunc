export { roomTables, roomFunctions, readKeys, readPrefix }

const roomTables = `
create table telefunc.rooms (
  room text primary key,
  head jsonb not null,
  end_channel text,
  expires_at bigint
);
create index on telefunc.rooms (end_channel);
create index on telefunc.rooms (expires_at) where expires_at is not null;

create table telefunc.cells (
  inc text not null,
  key text collate "C" not null,
  bytes bytea not null,
  version uuid not null default gen_random_uuid(),
  lapses_at bigint,
  expires_at bigint,
  expiring boolean generated always as (expires_at is not null) stored,
  digest text generated always as (md5(key)) stored,
  primary key (inc, digest, expiring)
);
create index on telefunc.cells (inc, lapses_at) where lapses_at is not null;
-- A key can be too long for a btree entry. Break ties on the full key when reading a page.
create index on telefunc.cells (inc, left(key, 64)) where not expiring;
-- Without these, Postgres sorts every cell of a prefix to read one page.
create statistics telefunc.cell_prefixes on (left(key, 64)) from telefunc.cells;
create index on telefunc.cells (expires_at) where expires_at is not null;

create table telefunc.directory (
  room text collate "C" primary key,
  tag text not null,
  version uuid not null default gen_random_uuid(),
  check_at bigint
);
create index on telefunc.directory (check_at);

create unlogged table telefunc.signs (
  server uuid primary key,
  until bigint not null
);`

const checks = `
create function telefunc.head_at(id text, moment bigint) returns jsonb language sql stable as $$
  select head from telefunc.rooms where room = id and (expires_at is null or expires_at > moment)
$$;

create function telefunc.cell_at(scope text, name text) returns telefunc.cells language sql stable as $$
  select * from telefunc.cells where inc = scope and digest = md5(name)
    and key = name and not expiring
$$;

create function telefunc.matches(scope text, expectations jsonb) returns boolean language sql stable as $$
  select not exists (
    select from jsonb_array_elements(expectations) item
    where (telefunc.cell_at(scope, item->>'key')).version::text is distinct from item->>'version'
  )
$$;

create function telefunc.beside(scope text, name text, rule jsonb) returns jsonb language plpgsql stable as $$
declare
  reference bytea;
  target bytea;
begin
  if rule is null or not starts_with(name, rule->>'of') then return null; end if;
  reference := (telefunc.cell_at(scope, (rule->>'reference') || substr(name, length(rule->>'of') + 1))).bytes;
  if reference is null then return null; end if;
  target := (telefunc.cell_at(scope, (rule->>'target') || convert_from(reference, 'UTF8'))).bytes;
  return jsonb_build_object('target', encode(target, 'base64'));
end $$;

create function telefunc.check_frame(frame jsonb, moment bigint) returns jsonb language plpgsql as $$
declare
  head jsonb := telefunc.head_at(frame->>'room', moment);
  scope text := frame->>'inc';
  lease text := frame->>'closingLease';
  rule jsonb := frame->'required'->'beside';
  name text;
begin
  if head->>'currentInc' is distinct from scope then return '{"kind":"stale-incarnation"}'; end if;
  if lease is null then
    if head->>'state' <> 'open' then return '{"kind":"stale-incarnation"}'; end if;
  elsif frame->>'lane' <> 'control' or head->>'state' <> 'closing'
    or head->'closeLease'->>'id' is distinct from lease or (head->'closeLease'->>'until')::bigint < moment then
    return '{"kind":"stale-incarnation"}';
  end if;
  for name in select jsonb_array_elements_text(frame->'required'->'keys') loop
    if (telefunc.cell_at(scope, name)).bytes is null or
      (starts_with(name, rule->>'of') and telefunc.beside(scope, name, rule)->>'target' is null) then
      return jsonb_build_object('kind', 'stale-cell', 'key', name);
    end if;
  end loop;
  return null;
end $$;`

const mutations = `
create function telefunc.write_cells(scope text, changes jsonb, moment bigint) returns jsonb language plpgsql as $$
declare
  item jsonb;
  counter jsonb;
  delta bigint;
  counters jsonb := '{}';
  name text;
begin
  for item in select value from jsonb_array_elements(changes->'mutations') loop
    name := item->>'key';
    if item->>'bytes' is null then
      delete from telefunc.cells where inc = scope and digest = md5(name) and key = name and not expiring;
    else
      insert into telefunc.cells(inc, key, bytes, lapses_at, expires_at)
        values (scope, name, decode(item->>'bytes', 'base64'), moment + (item->>'lapsesInMs')::bigint,
          moment + (item->>'ttlMs')::bigint)
      on conflict (inc, digest, expiring) do update set
        version = excluded.version, bytes = excluded.bytes, lapses_at = excluded.lapses_at,
        expires_at = excluded.expires_at where telefunc.cells.key = excluded.key;
      if not found then raise exception 'Conflicting cell keys'; end if;
    end if;
  end loop;
  for item in select value from jsonb_array_elements(changes->'counts') loop
    name := item->>'key';
    delta := (item->>'delta')::bigint;
    counter := convert_from((telefunc.cell_at(scope, name)).bytes, 'UTF8')::jsonb;
    if counter is null and not coalesce((item->>'create')::boolean, false) then continue; end if;
    if counter is null or delta <> 0 then
      delta := coalesce((counter->>'value')::bigint, 0) + delta;
      counter := jsonb_build_object('value', delta, 'changedAt', moment);
      insert into telefunc.cells(inc, key, bytes)
        values (scope, name, convert_to(format('{"value":%s,"changedAt":%s}', delta, moment), 'UTF8'))
      on conflict (inc, digest, expiring) do update set
        version = excluded.version, bytes = excluded.bytes, lapses_at = null where telefunc.cells.key = excluded.key;
      if not found then raise exception 'Conflicting cell keys'; end if;
    end if;
    counters := counters || jsonb_build_object(name, counter);
  end loop;
  return counters;
end $$;`

const heads = `
create function telefunc.retire(scope text, route text) returns void language plpgsql as $$
begin
  delete from telefunc.cells where inc = scope;
  update telefunc.lanes set name = null, retained = null
    where inc = scope and name is not null;
  if route is not null then perform pg_notify(route, 'end'); end if;
end $$;

create function telefunc.exchange_head(id text, expected jsonb, next_head jsonb, route text)
returns jsonb language plpgsql as $$
declare
  moment bigint;
  old telefunc.rooms;
  current_head jsonb;
  head jsonb := next_head->'head';
  scope text := head->>'currentInc';
  lease jsonb := head->'closeLease';
  deadline bigint;
  holds boolean;
begin
  perform set_config('synchronous_commit', 'off', true);
  perform pg_advisory_xact_lock(hashtextextended(id, 0));
  select * into old from telefunc.rooms where room = id;
  moment := telefunc.milliseconds();
  current_head := telefunc.head_at(id, moment);
  holds := case expected->>'form'
    when 'absent' then current_head is null
    when 'rev' then current_head->>'rev' = expected->>'rev'
      and telefunc.matches(current_head->>'currentInc', expected->'cells')
    when 'takeover' then current_head->>'rev' = expected->>'rev' and current_head->>'state' = 'closing'
      and (current_head->'closeLease'->>'until')::bigint < moment
    when 'finalize' then current_head->>'rev' = expected->>'rev' and current_head->>'state' = 'closing'
      and current_head->'closeLease'->>'id' = expected->>'lease'
  end;
  if holds is not true then return jsonb_build_object('kind', 'conflict', 'current', current_head); end if;
  if old.head->>'currentInc' is not null and old.head->>'currentInc' is distinct from scope then
    perform telefunc.retire(old.head->>'currentInc', old.end_channel);
  end if;
  deadline := moment + (next_head->>'ttlMs')::bigint;
  if deadline is not null then head := head || jsonb_build_object('expiresAt', deadline); end if;
  if lease is not null then
    lease := jsonb_build_object('id', lease->>'id', 'until', moment + (lease->>'durationMs')::bigint);
    head := head || jsonb_build_object('closeLease', lease);
  end if;
  insert into telefunc.rooms values (id, head, route, deadline)
    on conflict (room) do update set head = excluded.head, end_channel = excluded.end_channel,
      expires_at = excluded.expires_at;
  if scope is not null then perform telefunc.write_cells(scope, next_head, moment); end if;
  return jsonb_build_object('kind', 'committed', 'head', head);
end $$;

create function telefunc.drop_incarnation(id text, scope text, route text) returns void language plpgsql as $$
begin
  perform set_config('synchronous_commit', 'off', true);
  perform pg_advisory_xact_lock(hashtextextended(id, 0));
  if telefunc.head_at(id, telefunc.milliseconds())->>'currentInc' is distinct from scope then
    perform telefunc.retire(scope, route);
  end if;
end $$;`

const requestedKeys = `digest = any(array(select md5(k) from jsonb_array_elements_text(request->'keys') k))
      and key in (select jsonb_array_elements_text(request->'keys'))`

const operations = `
create function telefunc.apply(id text, scope text, plan jsonb) returns jsonb language plpgsql as $$
declare
  moment bigint;
  head jsonb;
  answer jsonb;
  member_id text;
  prefix text;
begin
  perform set_config('synchronous_commit', 'off', true);
  perform pg_advisory_xact_lock(hashtextextended(id, 0));
  moment := telefunc.milliseconds();
  head := telefunc.head_at(id, moment);
  if head->>'currentInc' is distinct from scope or head->>'state' <> 'open' then
    return '{"kind":"stale-incarnation"}';
  end if;
  if not telefunc.matches(scope, plan->'expect') then return '{"kind":"conflict"}'; end if;
  for prefix in select jsonb_array_elements_text(plan->'prefixes') loop
    delete from telefunc.cells where inc = scope and starts_with(key, prefix) and not expiring;
  end loop;
  for member_id in select jsonb_array_elements_text(plan->'members') loop
    update telefunc.lanes set name = null, retained = null
      where inc = scope and member = member_id and name is not null;
    update telefunc.lanes set retained = null
      where inc = scope and lane = 'semantic' and retained->>'owner' = member_id;
  end loop;
  answer := jsonb_build_object('kind', 'done', 'counters', telefunc.write_cells(scope, plan, moment));
  if plan->>'commit' is not null then
    answer := answer || jsonb_build_object('commit', telefunc.append(jsonb_build_array(plan->'commit'), moment)->0);
  end if;
  return answer;
end $$;

create function telefunc.check_in(id text, scope text, request jsonb) returns jsonb language plpgsql as $$
declare
  moment bigint;
  head jsonb;
  keep jsonb := request->'keep';
  kept boolean;
begin
  perform pg_advisory_xact_lock(hashtextextended(id, 0));
  moment := telefunc.milliseconds();
  head := telefunc.head_at(id, moment);
  if head->>'currentInc' is distinct from scope or head->>'state' <> 'open' then
    return '{"kind":"stale-incarnation"}';
  end if;
  kept := keep is not null and (telefunc.cell_at(scope, keep->>'key')).bytes is not null;
  if kept then
    perform telefunc.write_cells(scope, jsonb_build_object('mutations', jsonb_build_array(keep)), moment);
  end if;
  return jsonb_build_object(
    'kind', 'checked-in', 'kept', kept, 'head', head, 'now', moment,
    'cells', array(select json_build_array(key, encode(bytes, 'base64')) from telefunc.cells
      where inc = scope and not expiring and ${requestedKeys}),
    'lapsed', array(select key from telefunc.cells
      where inc = scope and lapses_at < moment and starts_with(key, request->>'lapsing')),
    'controlSeq', coalesce((select seq from telefunc.lanes
      where inc = scope and lane = 'control' and name is not null), 0)
  );
end $$;`

const roomFunctions = [checks, mutations, heads, operations].join('\n')

const readKeys = readCells(`
    where inc = $2 and expiring = (request ? 'expiring') and (not expiring or expires_at > moment)
      and ${requestedKeys}`)

const readPrefix = readCells(`
    where inc = $2 and not expiring
      and starts_with(left(key, 64), left(request->>'prefix', 64))
      and starts_with(key, request->>'prefix')
      and (request->>'after' is null or
        (left(key, 64), key) > (left(request->>'after', 64), request->>'after'))
    order by left(key, 64), key limit (request->>'limit')::int`)

function readCells(filter: string) {
  return `
with clock as (select telefunc.milliseconds() as moment), input as (select $3::text::jsonb as request)
select case when telefunc.head_at($1, moment)->>'currentInc' = $2 then
  json_build_object('now', moment, 'cells', array(
    select json_build_object('key', key, 'bytes', encode(bytes, 'base64'),
      'version', version, 'lapsed', lapses_at < moment, 'beside', telefunc.beside(inc, key, request->'beside'))
    from telefunc.cells${filter}
  ))
end as value from clock, input`
}
