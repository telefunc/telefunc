export { ACCESS_ROWS, USABLE_SCHEMAS, ACCESS_QUERY, ROLE_QUERY, LOCKED_TABLES }

// What a Postgres session asks about its role: what it sees of each table, and the tables its transaction locked.

/** What the current role sees of each table (`AccessRow`). */
const ACCESS_ROWS = `select coalesce(json_agg(json_build_array(n.nspname || '.' || c.relname,
    case when has_table_privilege(c.oid, 'SELECT') then 'table'
      when not exists (select from pg_attribute a where a.attrelid = c.oid and a.attnum > 0 and not a.attisdropped
        and not has_column_privilege(c.oid, a.attnum, 'SELECT')) then 'columns' end,
    row_security_active(c.oid))), '[]')
  from pg_class c join pg_namespace n on n.oid = c.relnamespace
  where c.relkind in ('r', 'p', 'v', 'm', 'f')
    and n.nspname not in ('pg_catalog', 'information_schema') and n.nspname !~ '^pg_toast'`

/** The schemas the current role may use: a `search_path` naming another one skips it. */
const USABLE_SCHEMAS = `select coalesce(json_agg(nspname), '[]') from pg_namespace
  where has_schema_privilege(oid, 'USAGE')`

/** The current role, what it sees of each table, and the schemas it may use: run as the role it asks about
 *  (`row_security_active()` takes none). */
const ACCESS_QUERY = `select json_build_object('role', current_user, 'access', (${ACCESS_ROWS}),
  'schemas', (${USABLE_SCHEMAS}))::text`

/** `ACCESS_QUERY`, without what the role sees when it's one of those its parameter lists (a JSON array): `null`. */
const ROLE_QUERY = `select json_build_object('role', current_user, 'access', case when current_user::text in
  (select json_array_elements_text($1::text::json)) then null else (${ACCESS_ROWS}) end,
  'schemas', (${USABLE_SCHEMAS}))::text`

/** The tables the transaction locked as a write does, or more strongly (`TRUNCATE`): an explicit `LOCK TABLE`, which
 *  writes nothing, lists its table too. A temporary one is its session's own. */
const LOCKED_TABLES = `select n.nspname || '.' || c.relname from pg_locks l
  join pg_class c on c.oid = l.relation join pg_namespace n on n.oid = c.relnamespace
  where l.locktype = 'relation' and l.pid = pg_backend_pid() and c.relkind in ('r', 'p', 'v', 'm', 'f')
    and c.relpersistence <> 't'
    and l.mode in ('RowExclusiveLock', 'ShareRowExclusiveLock', 'ExclusiveLock', 'AccessExclusiveLock')`
