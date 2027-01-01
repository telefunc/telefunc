export { schema, starts, readPage, MIN_HISTORY }

import { roomTables, roomFunctions } from './roomSchema.js'

const MIN_HISTORY = 30_000
/** A quiet broadcast goes on with its numbers for at least a day. */
const BROADCAST_HISTORY = 86_400_000
const tables = `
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
);`

const collect = `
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
end $$;`

const append = `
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
      greatest(replay_ms, case when l.inc is null then ${BROADCAST_HISTORY} else ${MIN_HISTORY} end) as horizon,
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
end $$;`

const publish = `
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

// A second installer checks the schema in a new statement after taking the lock.
const schema = `
do $install$
declare
  schema_owner name;
begin
  perform pg_advisory_xact_lock(hashtextextended('telefunc.install', 0));
  select pg_get_userbyid(nspowner) into schema_owner from pg_namespace where nspname = 'telefunc';
  if not found then
    create schema telefunc;
  elsif schema_owner <> current_user then
    raise sqlstate 'TF001';
  elsif obj_description('telefunc'::regnamespace, 'pg_namespace') = 'telefunc 1' then
    return;
  elsif exists (select from pg_class where relnamespace = 'telefunc'::regnamespace) or
        exists (select from pg_proc where pronamespace = 'telefunc'::regnamespace) or
        obj_description('telefunc'::regnamespace, 'pg_namespace') is not null then
    raise sqlstate 'TF001';
  end if;
  comment on schema telefunc is 'telefunc 1';
  ${tables}
  ${roomTables}
  ${collect}
  ${roomFunctions}
  ${append}
  ${publish}
end $install$`

const starts = `
select json_build_object(
  'rooms', (
    select json_object_agg(end_channel, head->>'state') from telefunc.rooms
    where end_channel in (select jsonb_array_elements_text($2::text::jsonb))
      and (expires_at is null or expires_at > telefunc.milliseconds())
  ),
  'lanes', array(
    select json_build_object('id', id::text, 'channels', channels, 'seq', seq, 'reliable', reliable)
    from telefunc.lanes where channels && array(select jsonb_array_elements_text($1::text::jsonb))
  )
) as value`

// Limit the result before fetching any bodies. One large message gets a page of its own.
const readPage = `
with clock as (select telefunc.milliseconds() as now), requests as (
  select * from jsonb_to_recordset($1::text::jsonb) as request(
    id bigint, kind text, route text, after_seq bigint, replay bigint
  )
), lanes as materialized (
  select r.*, l.channels, l.seq, coalesce((l.reliable->>r.kind)::bigint, 0) as reliable
  from requests r join telefunc.lanes l on l.id = r.id and r.route = any(l.channels)
), candidates as (
  select m.lane, m.seq, octet_length(m.payload) as bytes
  from clock, lanes l join telefunc.messages m on m.lane = l.id and m.kind = l.kind and m.seq > l.after_seq
  where m.expires_at > clock.now and (m.seq > l.replay or m.replay_until > clock.now)
  order by m.seq, m.lane limit 257
), sizes as (
  select *, sum(bytes) over (order by seq, lane) - bytes as before from candidates
), page as (
  select * from sizes where before = 0 or before + bytes <= 1048576 order by seq, lane limit 256
)
select json_build_object(
  'lanes', array(select json_build_object('id', id::text, 'kind', kind, 'channels', channels,
    'seq', seq, 'reliable', reliable) from lanes),
  'more', (select count(*) from candidates) > (select count(*) from page),
  'messages', array(
    select json_build_object('id', m.lane::text, 'seq', m.seq, 'kind', m.kind, 'timestamp', m.sent_at,
      'previous', m.previous, 'previousOther', m.previous_other, 'lossy', m.lossy,
      'token', m.token, 'payload', encode(m.payload, 'base64'))
    from page join telefunc.messages m using (lane, seq) order by m.seq, m.lane
  )
) as value`
