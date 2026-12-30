export { schema, starts, readPage }

const tables = `
create table telefunc.lanes (
  id bigint generated always as identity primary key,
  name text unique,
  channels text[] not null,
  seq bigint not null default 0,
  sent_at bigint not null default 0,
  reliable jsonb not null default '{}',
  forget_at bigint
);
create index on telefunc.lanes using gin (channels);
create index on telefunc.lanes (forget_at) where forget_at is not null;

create unlogged table telefunc.messages (
  lane bigint not null,
  seq bigint not null,
  kind text not null,
  sent_at bigint not null,
  previous bigint,
  payload bytea not null,
  replay_until bigint not null,
  expires_at bigint not null,
  primary key (lane, seq)
);
create index on telefunc.messages (expires_at);

create unlogged table telefunc.senders (
  server uuid primary key,
  batch bigint not null,
  answers jsonb,
  expires_at bigint not null
);`

const collect = `
create function telefunc.milliseconds() returns bigint language sql volatile as $$
  select floor(extract(epoch from clock_timestamp()) * 1000)::bigint
$$;

create function telefunc.collect(amount int) returns bigint language plpgsql as $$
declare
  moment bigint := telefunc.milliseconds();
begin
  delete from telefunc.messages where ctid in (
    select ctid from telefunc.messages where expires_at <= moment
    order by expires_at limit amount for update skip locked
  );
  delete from telefunc.lanes where id in (
    select id from telefunc.lanes where forget_at <= moment and seq < moment
    order by forget_at limit amount for update skip locked
  );
  delete from telefunc.senders where server in (
    select server from telefunc.senders where expires_at <= moment for update skip locked
  );
  return least(
    (select min(expires_at) from telefunc.messages),
    (select min(forget_at) from telefunc.lanes),
    (select min(expires_at) from telefunc.senders)
  ) - moment;
end $$;`

const append = `
create function telefunc.append(frame jsonb) returns jsonb language plpgsql as $$
declare
  target telefunc.lanes;
  route text;
  kind text := frame->>'kind';
  channels text[] := array(select jsonb_array_elements_text(frame->'channels'));
  moment bigint;
  previous bigint;
  keep bigint := (frame->>'keep')::bigint;
  body bytea := decode(frame->>'payload', 'base64');
begin
  perform set_config('synchronous_commit', 'off', true);
  select * into target from telefunc.lanes where name = frame->>'name' for update;
  if not found then
    insert into telefunc.lanes(name, channels) values (frame->>'name',
      array(select jsonb_array_elements_text(coalesce(frame->'routes', frame->'channels'))))
    returning * into target;
  end if;
  moment := greatest(telefunc.milliseconds(), target.sent_at);
  target.seq := greatest(target.seq + 1, moment);
  if not (frame->>'lossy')::boolean then
    previous := coalesce((target.reliable->>kind)::bigint, 0);
    target.reliable := target.reliable || jsonb_build_object(kind, target.seq);
  end if;
  update telefunc.lanes set
    seq = target.seq, sent_at = moment, reliable = target.reliable,
    forget_at = moment + greatest(keep * 2, 60000)
  where id = target.id;
  insert into telefunc.messages values (
    target.id, target.seq, kind, moment, previous, body,
    moment + keep, moment + greatest(10000, keep)
  );
  foreach route in array channels loop
    perform pg_notify(route, target.id::text);
  end loop;
  return jsonb_build_object('kind', 'accepted', 'seq', target.seq, 'timestamp', moment);
end $$;`

const publish = `
create function telefunc.publish(sender uuid, number bigint, frames jsonb, lifetime bigint, retry boolean)
returns jsonb language plpgsql as $$
declare
  last_send telefunc.senders;
  frame jsonb;
  results jsonb[] := '{}';
  lock_id bigint;
begin
  perform set_config('synchronous_commit', 'off', true);
  if not retry then
    insert into telefunc.senders values (sender, 0, null, 0) on conflict do nothing;
  end if;
  select * into last_send from telefunc.senders where server = sender for update;
  if not found or last_send.batch > number then return null; end if;
  if last_send.batch = number then return last_send.answers; end if;

  -- Also locks names that have no lane yet.
  for lock_id in
    select distinct hashtextextended(value->>'name', 1) from jsonb_array_elements(frames) order by 1
  loop
    perform pg_advisory_xact_lock(lock_id);
  end loop;
  for frame in select value from jsonb_array_elements(frames) loop
    results := array_append(results, telefunc.append(frame));
  end loop;
  update telefunc.senders set batch = number, answers = to_jsonb(results),
    expires_at = telefunc.milliseconds() + lifetime where server = sender;
  perform telefunc.collect(jsonb_array_length(frames) + 10);
  return to_jsonb(results);
end $$;`

// A second installer checks the schema in a new statement after taking the lock.
const schema = `
do $install$
begin
  perform pg_advisory_xact_lock(hashtextextended('telefunc.install', 0));
  perform set_config('search_path', 'pg_catalog,pg_temp', true);
  if exists (select from pg_namespace where nspname = 'telefunc') then
    if not exists (select from pg_class where relnamespace = 'telefunc'::regnamespace) and
       not exists (select from pg_proc where pronamespace = 'telefunc'::regnamespace) and
       obj_description('telefunc'::regnamespace, 'pg_namespace') is null then
      null;
    elsif not exists (
      select from pg_namespace where nspname = 'telefunc' and nspowner = current_user::regrole
        and obj_description(oid, 'pg_namespace') = 'telefunc 1'
    ) then raise sqlstate 'TF001';
    else return; end if;
  else
    create schema telefunc;
  end if;
  comment on schema telefunc is 'telefunc 1';
  ${tables}
  ${collect}
  ${append}
  ${publish}
end $install$`

const starts = `
select json_build_object(
  'lanes', array(
    select json_build_object('id', id::text, 'channels', channels, 'seq', seq, 'reliable', reliable)
    from telefunc.lanes where channels && array(select jsonb_array_elements_text($1::text::jsonb))
  )
) as value`

// Limit the result before fetching any bodies. One large message gets a page of its own.
const readPage = `
with clock as (select telefunc.milliseconds() as now), requests as (
  select * from jsonb_to_recordset($1::text::jsonb) as request(id bigint, kind text, after_seq bigint, replay bigint)
), lanes as materialized (
  select r.*, l.channels, l.seq, coalesce((l.reliable->>r.kind)::bigint, 0) as reliable
  from requests r join telefunc.lanes l on l.id = r.id
), candidates as (
  select m.lane, m.seq, octet_length(m.payload) as bytes
  from clock, lanes l join telefunc.messages m on m.lane = l.id and m.kind = l.kind and m.seq > l.after_seq
  where m.expires_at > clock.now and (m.seq > l.replay or m.replay_until > clock.now)
  order by m.seq, m.lane limit 257
), sizes as (
  select *, sum(bytes) over (order by seq, lane) - bytes as before from candidates
), page as (
  select * from sizes where before < 1048576 order by seq, lane limit 256
)
select json_build_object(
  'lanes', array(select json_build_object('id', id::text, 'kind', kind, 'channels', channels, 'seq', seq, 'reliable', reliable) from lanes),
  'more', (select count(*) from candidates) > (select count(*) from page),
  'messages', array(
    select json_build_object('id', m.lane::text, 'seq', m.seq, 'kind', m.kind, 'timestamp', m.sent_at,
      'previous', m.previous, 'payload', encode(m.payload, 'base64'))
    from page join telefunc.messages m using (lane, seq) order by m.seq, m.lane
  )
) as value`
