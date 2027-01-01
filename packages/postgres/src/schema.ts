export { schema, starts, readPage, readKeys, readPrefix, MIN_HISTORY }

import { migrations } from './migrations/index.js'

const MIN_HISTORY = 30_000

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
  end if;
  if to_regprocedure('telefunc.milliseconds()') is null then
    if exists (
      select from pg_depend where refclassid = 'pg_namespace'::regclass and refobjid = 'telefunc'::regnamespace
        and classid <> 'pg_default_acl'::regclass
    ) then raise sqlstate 'TF001'; end if;
    create table telefunc.migrations (id int primary key, at timestamptz not null default now());
  end if;
  ${migrations.map(applyMigration).join('\n')}
end $install$`

function applyMigration(sql: string, index: number) {
  const id = index + 1
  return `
  if not exists (select from telefunc.migrations where id = ${id}) then
    ${sql}
    insert into telefunc.migrations (id) values (${id});
  end if;`
}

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

const readKeys = readCells(`
    where inc = $2 and expiring = (request ? 'expiring') and (not expiring or expires_at > moment)
      and digest = any(array(select md5(k) from jsonb_array_elements_text(request->'keys') k))
      and key in (select jsonb_array_elements_text(request->'keys'))`)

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
