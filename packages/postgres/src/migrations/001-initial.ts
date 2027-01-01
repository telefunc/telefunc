export { initial }

const initial = `
create table telefunc.lanes (
  id bigint generated always as identity primary key,
  name text unique,
  inc text,
  lane text,
  member text,
  track text,
  retained jsonb,
  channels text[] not null,
  seq bigint not null default 0,
  sent_at bigint not null default 0,
  reliable jsonb not null default '{}',
  forget_at bigint
) with (fillfactor = 70);
create index on telefunc.lanes (inc, member) where inc is not null;
create index on telefunc.lanes (inc, track) where track is not null;
create index on telefunc.lanes using gin (channels);
create index on telefunc.lanes (forget_at) where inc is null or name is null;

create unlogged table telefunc.messages (
  lane bigint not null,
  seq bigint not null,
  kind text not null,
  sent_at bigint not null,
  previous bigint not null,
  previous_other bigint,
  lossy boolean not null,
  token uuid,
  payload bytea not null,
  replay_until bigint not null,
  expires_at bigint not null,
  primary key (lane, seq)
);
create index on telefunc.messages (expires_at);
create index on telefunc.messages (token) where token is not null;

create unlogged table telefunc.senders (
  server uuid primary key,
  batch bigint not null,
  answers jsonb,
  expires_at bigint not null
);

-- Postgres empties it when it recovers from a crash or a standby takes over, which can lose the latest numbers.
create unlogged table telefunc.uptime (
  is_only boolean primary key default true,
  since bigint not null
);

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
);

create function telefunc.milliseconds() returns bigint language sql volatile as $$
  select floor(extract(epoch from clock_timestamp()) * 1000)::bigint
$$;

create function telefunc.collect(amount int, idle boolean default false) returns bigint language plpgsql as $$
declare
  moment bigint := telefunc.milliseconds();
  id_to_check text;
  expired telefunc.rooms;
begin
  -- Publishing already holds lane locks. Only the timer takes room locks here.
  if idle then
    perform set_config('synchronous_commit', 'off', true);
    for id_to_check in select room from telefunc.rooms where expires_at <= moment limit amount loop
      if not pg_try_advisory_xact_lock(hashtextextended(id_to_check, 0)) then continue; end if;
      delete from telefunc.rooms where room = id_to_check and expires_at <= moment returning * into expired;
      if found then perform telefunc.retire(expired.head->>'currentInc', expired.end_channel); end if;
    end loop;
  end if;
  delete from telefunc.messages where ctid in (
    select ctid from telefunc.messages where expires_at <= moment
    order by expires_at limit amount for update skip locked
  );
  delete from telefunc.lanes where id in (
    select id from telefunc.lanes where (inc is null or name is null) and forget_at <= moment and seq < moment * 1000
      and (name is null or pg_try_advisory_xact_lock(hashtextextended(name, 1)))
    order by forget_at limit amount for update skip locked
  );
  delete from telefunc.senders where server in (
    select server from telefunc.senders where expires_at <= moment for update skip locked
  );
  delete from telefunc.cells where ctid in (
    select ctid from telefunc.cells where expires_at <= moment
    order by expires_at limit amount for update skip locked
  );
  if not idle then return null; end if;
  delete from telefunc.signs where until <= moment;
  return least(
    (select min(expires_at) from telefunc.rooms),
    (select min(until) from telefunc.signs),
    (select min(expires_at) from telefunc.cells),
    (select min(expires_at) from telefunc.messages),
    (select min(forget_at) from telefunc.lanes where inc is null or name is null),
    (select min(expires_at) from telefunc.senders)
  ) - moment;
end $$;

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
end $$;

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
end $$;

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
end $$;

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
      where inc = scope and not expiring and digest = any(array(select md5(k) from jsonb_array_elements_text(request->'keys') k))
      and key in (select jsonb_array_elements_text(request->'keys'))),
    'lapsed', array(select key from telefunc.cells
      where inc = scope and lapses_at < moment and starts_with(key, request->>'lapsing')),
    'controlSeq', coalesce((select seq from telefunc.lanes
      where inc = scope and lane = 'control' and name is not null), 0)
  );
end $$;

create function telefunc.append(frames jsonb, moment bigint, replay_ms bigint default 0) returns jsonb language plpgsql as $$
declare
  results jsonb;
  up_since bigint;
begin
  select since into up_since from telefunc.uptime;
  if not found then
    insert into telefunc.uptime(since) values (moment) on conflict do nothing;
    select since into up_since from telefunc.uptime;
  end if;
  -- Replace a refused frame by its answer, which has no lane name.
  if jsonb_path_exists(frames, '$[*].inc') then
    select jsonb_agg(case when value ? 'inc' then coalesce(telefunc.check_frame(value, moment), value)
      else value end order by ordinality) into frames
      from jsonb_array_elements(frames) with ordinality;
  end if;
  insert into telefunc.lanes(name, inc, lane, member, track, channels)
    select distinct on (f->>'name') f->>'name', f->>'inc', f->>'lane', f->>'member', f->>'track',
      array(select jsonb_array_elements_text(f->'channels'))
    from jsonb_array_elements(frames) f where f ? 'name'
    on conflict do nothing;

  with numbered as (
    select f, ordinality, l.id, f->>'kind' as kind, (f->>'keep')::bigint as keep,
      (f->>'lossy')::boolean as lossy, greatest(moment, l.sent_at, up_since) as sent_at,
      greatest(replay_ms, case when l.inc is null then 86400000 else 30000 end) as horizon,
      -- A lane starts at the time in microseconds, which no lane's numbers catch up with. So they are above those of a
      -- forgotten lane, and those a crash took. A control lane starts at 1.
      case when l.lane = 'control' or l.sent_at >= up_since then l.seq else greatest(l.seq, moment * 1000) end
        + row_number() over (partition by l.id order by ordinality) as seq,
      l.reliable
    from jsonb_array_elements(frames) with ordinality as input(f, ordinality)
    left join telefunc.lanes l on l.name = f->>'name'
  ), written as (
    insert into telefunc.messages
      select id, seq, kind, sent_at,
        coalesce(max(seq) filter (where not lossy) over
          (partition by id, kind order by seq rows between unbounded preceding and 1 preceding),
          (reliable->>kind)::bigint, 0),
        case kind
          when 'text' then coalesce(max(seq) filter (where kind = 'binary' and not lossy) over earlier,
            (reliable->>'binary')::bigint)
          when 'binary' then coalesce(max(seq) filter (where kind = 'text' and not lossy) over earlier,
            (reliable->>'text')::bigint)
        end,
        lossy, (f->>'token')::uuid, decode(f->>'payload', 'base64'), sent_at + keep, sent_at + greatest(10000, keep)
      from numbered where id is not null
      window earlier as (partition by id order by seq rows between unbounded preceding and 1 preceding)
  ), last_in_lane as (
    select id, max(seq) as seq, max(sent_at) as sent_at, max(horizon) as horizon,
      jsonb_object_agg(kind, seq order by seq) filter (where not lossy) as reliable,
      (array_agg(jsonb_build_object('payload', f->>'payload', 'owner', f->>'owner',
        'seq', seq, 'timestamp', sent_at) order by seq desc) filter (where (f->>'retain')::boolean))[1] as retained
    from numbered where id is not null group by id
  ), advanced as (
    update telefunc.lanes l set seq = last.seq, sent_at = last.sent_at,
      reliable = l.reliable || coalesce(last.reliable, '{}'),
      retained = coalesce(last.retained, l.retained),
      forget_at = case
        when l.forget_at > moment + last.horizon then l.forget_at
        else moment + last.horizon * 2 end
    from last_in_lane last where last.id = l.id
  ), bells as (
    select distinct id, jsonb_array_elements_text(f->'channels') as route from numbered
  ), notified as (
    select pg_notify(route, id::text) from bells
  )
  select jsonb_agg(case when id is null then f
    else jsonb_build_object('kind', 'accepted', 'seq', seq, 'timestamp', sent_at) end order by ordinality)
  into results from numbered cross join (select count(*) from notified) sent;
  return results;
end $$;

create function telefunc.publish(sender uuid, number bigint, frames jsonb, replay_ms bigint, evicted jsonb)
returns jsonb language plpgsql as $$
declare
  last_send telefunc.senders;
  results jsonb;
  lock_id bigint;
begin
  perform set_config('synchronous_commit', 'off', true);
  -- Collection can delete an expired sender between the insert and the lock.
  loop
    insert into telefunc.senders values (sender, 0, null, 0) on conflict do nothing;
    select * into last_send from telefunc.senders where server = sender for update;
    exit when found;
  end loop;
  if last_send.batch > number then return null; end if;
  if last_send.batch = number then return last_send.answers; end if;

  for lock_id in
    select distinct hashtextextended(value->>'room', 0) from jsonb_array_elements(frames)
    where value ? 'room' order by 1
  loop
    perform pg_advisory_xact_lock(lock_id);
  end loop;
  -- Also locks names that have no lane yet.
  for lock_id in
    select distinct hashtextextended(value->>'name', 1) from jsonb_array_elements(frames) order by 1
  loop
    perform pg_advisory_xact_lock(lock_id);
  end loop;
  results := telefunc.append(frames, telefunc.milliseconds(), replay_ms);
  if jsonb_array_length(evicted) > 0 then
    update telefunc.messages set replay_until = sent_at, expires_at = sent_at + 10000
      where token in (select jsonb_array_elements_text(evicted)::uuid);
  end if;
  update telefunc.senders set batch = number, answers = results,
    expires_at = telefunc.milliseconds() + replay_ms + 60000 where server = sender;
  perform telefunc.collect(jsonb_array_length(frames) + 10);
  return results;
end $$;`
