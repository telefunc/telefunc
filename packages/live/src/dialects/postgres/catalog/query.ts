export { CATALOG_QUERY }
export type { CatalogRow, FunctionRow, SupportFunction }

import type { AccessRow } from '../../../core/catalog.js'
import { ACCESS_ROWS, USABLE_SCHEMAS } from '../access.js'

type CatalogRow = {
  database: string
  role: string
  access: AccessRow[]
  schemas: string[]
  searchPath: string[]
  /** The `default_transaction_isolation` sessions start with. */
  isolation: string
  serverVersion: number
  encoding: string
  /** Where its own collation comes from: `c` (libc), `i` (ICU) or `b` (built in). */
  provider: string
  collate: string
  locale: string
  lowerI: string
  functions: FunctionRow[]
  volatileFunctions: string[]
  setReturningFunctions: string[]
  aggregates: string[]
  domains: [schema: string, name: string, baseSchema: string, baseName: string][]
  tables: {
    schema: string
    name: string
    /** A view's query; a materialized view is a table that `REFRESH` alone writes. */
    view: string | null
    barrier: boolean
    rls: boolean
    columns: [
      name: string,
      category: string,
      type: string,
      sqlType: string,
      collation: string,
      deterministic: boolean,
      notNull: boolean,
      generated: boolean,
      baseSchema: string,
      baseName: string,
      typmod: number,
      collationSchema: string | null,
      /** As the database's (`CatalogRow.provider`), or `d` for its own collation. */
      provider: string | null,
      locale: string | null,
      /** The type of an array's elements. */
      element: [category: string, type: string, sqlType: string, schema: string] | null,
      /** An enum's values, in their order. */
      labels: string[] | null,
    ][]
    primaryKey: string[] | null
    /** Its row-level security policies: the command each is for (`*`: any), the roles it is for, none for every role, and
     *  its `USING` and `WITH CHECK`. */
    policies:
      | [command: string, permissive: boolean, roles: string[], using: string | null, withCheck: string | null][]
      | null
    /** Its triggers: the events each fires on (`pg_trigger.tgtype`), its function's language and `CREATE FUNCTION`. */
    triggers: [type: number, language: string, definition: string][] | null
    /** Its rules: the event each fires on (`pg_rewrite.ev_type`), and its `CREATE RULE`. */
    rules: [event: string, definition: string][] | null
    /** The functions its column defaults call. */
    defaultCalls: string[] | null
    referencedBy:
      | [table: string, columns: string[], parentColumns: string[], onDelete: string, onUpdate: string][]
      | null
    /** The tables it inherits from (`pg_inherits`). */
    parents: string[] | null
    /** The columns its partition key names, in expressions too. */
    partitionKey: string[] | null
  }[]
}

/** A function of the app's. */
type FunctionRow = {
  name: string
  writing: boolean
  committing: boolean
  defaults: string | null
  argumentNames: string[] | null
  argumentModes: string[] | null
  inputCount: number
  variadic: boolean
  language: string
  /** Its `CREATE FUNCTION`, in SQL or PL/pgSQL. */
  definition: string | null
  returns: [schema: string, type: string]
  support: SupportFunction[] | null
}

/** An aggregate's support function (`pg_aggregate`); `ownC`: Postgres's own, in C. */
type SupportFunction = { name: string; ownC: boolean; volatile: boolean }

/** Whether the function `p`, in language `l`, is one of `Catalog.writingFunctions`. */
const WRITING = `(l.lanname not in ('c', 'internal') or p.prokind = 'p')`

/** Whether the procedure `p`, in language `l`, is one of `Catalog.committingProcedures`. */
const COMMITTING = `p.prokind = 'p' and (l.lanname in ('c', 'internal') or p.prosrc ~* 'commit|call')`

// One round trip: everything the matcher needs to know about the database's tables. `domain_bases`: each domain, the
// type it is over through domains over domains, and the innermost modifier on the way (`char(4)` under two domains).
const CATALOG_QUERY = `with recursive domains (oid, base, typmod) as (
    select t.oid, t.typbasetype, t.typtypmod from pg_type t where t.typtype = 'd'
  union all
    select d.oid, t.typbasetype, case when t.typtypmod <> -1 then t.typtypmod else d.typmod end
    from domains d join pg_type t on t.oid = d.base where t.typtype = 'd'
), domain_bases as (
  select d.oid, d.base, d.typmod from domains d join pg_type b on b.oid = d.base where b.typtype <> 'd'
)
select json_build_object(
  'database', current_database(),
  'role', current_user,
  'access', (${ACCESS_ROWS}),
  'schemas', (${USABLE_SCHEMAS}),
  'searchPath', current_schemas(false),
  'isolation', (select reset_val from pg_settings where name = 'default_transaction_isolation'),
  'serverVersion', current_setting('server_version_num')::int,
  'encoding', pg_encoding_to_char(d.encoding),
  'provider', coalesce(to_jsonb(d) ->> 'datlocprovider', 'c'),
  'collate', d.datcollate,
  'locale', coalesce(to_jsonb(d) ->> 'datlocale', to_jsonb(d) ->> 'daticulocale', d.datctype),
  'lowerI', lower('I'),
  'functions', (select coalesce(json_agg(json_build_object(
      'name', p.proname, 'writing', ${WRITING}, 'committing', ${COMMITTING},
      'defaults', pg_get_expr(p.proargdefaults, 0), 'argumentNames', p.proargnames, 'argumentModes', p.proargmodes,
      'inputCount', p.pronargs, 'variadic', p.provariadic <> 0, 'language', l.lanname,
      'definition', case when l.lanname = 'plpgsql' or l.lanname = 'sql' and p.prokind in ('f', 'p')
        then pg_get_functiondef(p.oid) end,
      'returns', (select json_build_array(tn.nspname, t.typname)
        from pg_type t join pg_namespace tn on tn.oid = t.typnamespace
        where t.oid = p.prorettype),
      'support', (select json_agg(json_build_object('name', s.proname,
          'ownC', sn.nspname = 'pg_catalog' and sl.lanname in ('internal', 'c'), 'volatile', s.provolatile = 'v'))
        from pg_aggregate a
        cross join unnest(array[a.aggtransfn, a.aggfinalfn, a.aggcombinefn, a.aggmtransfn, a.aggminvtransfn,
          a.aggmfinalfn]) f (oid)
        join pg_proc s on s.oid = f.oid join pg_namespace sn on sn.oid = s.pronamespace
        join pg_language sl on sl.oid = s.prolang
        where a.aggfnoid = p.oid))), '[]') from pg_proc p
    join pg_namespace n on n.oid = p.pronamespace join pg_language l on l.oid = p.prolang
    where n.nspname not in ('pg_catalog', 'information_schema') and p.prorettype <> 'trigger'::regtype),
  'volatileFunctions', (select coalesce(json_agg(distinct p.proname), '[]') from pg_proc p where p.provolatile = 'v'),
  'setReturningFunctions', (select coalesce(json_agg(distinct p.proname), '[]') from pg_proc p where p.proretset),
  'aggregates', (select coalesce(json_agg(distinct p.proname), '[]') from pg_proc p where p.prokind = 'a'),
  'domains', (select coalesce(json_agg(json_build_array(n.nspname, t.typname, bn.nspname, bt.typname)), '[]')
    from domain_bases db join pg_type t on t.oid = db.oid join pg_namespace n on n.oid = t.typnamespace
    join pg_type bt on bt.oid = db.base join pg_namespace bn on bn.oid = bt.typnamespace),
  'tables', (select coalesce(json_agg(json_build_object(
    'schema', n.nspname,
    'name', c.relname,
    'view', case when c.relkind = 'v' then pg_get_viewdef(c.oid) end,
    'barrier', coalesce(array_to_string(c.reloptions, ',') like '%security_barrier%', false),
    'rls', c.relrowsecurity,
    'columns', (select coalesce(json_agg(json_build_array(a.attname, t.typcategory, t.typname,
        quote_ident(tn.nspname) || '.' || quote_ident(t.typname), coalesce(co.collname, ''),
        coalesce(co.collisdeterministic, true), a.attnotnull, a.attgenerated <> '', bn.nspname, bt.typname,
        case when t.typtype = 'd' then db.typmod else a.atttypmod end, cn.nspname, co.collprovider,
        coalesce(to_jsonb(co) ->> 'colllocale', to_jsonb(co) ->> 'colliculocale', co.collctype),
        (select json_build_array(e.typcategory, e.typname,
            quote_ident(en.nspname) || '.' || quote_ident(e.typname), en.nspname)
          from pg_type e join pg_namespace en on en.oid = e.typnamespace
          where bt.typcategory = 'A' and e.oid = bt.typelem),
        (select json_agg(e.enumlabel order by e.enumsortorder) from pg_enum e where e.enumtypid = bt.oid)
        ) order by a.attnum), '[]')
      from pg_attribute a join pg_type t on t.oid = a.atttypid join pg_namespace tn on tn.oid = t.typnamespace
      left join domain_bases db on db.oid = t.oid join pg_type bt on bt.oid = coalesce(db.base, t.oid)
      join pg_namespace bn on bn.oid = bt.typnamespace
      left join pg_collation co on co.oid = a.attcollation left join pg_namespace cn on cn.oid = co.collnamespace
      where a.attrelid = c.oid and a.attnum > 0 and not a.attisdropped),
    'primaryKey', (select json_agg(a.attname order by k.ord) from pg_index i
      cross join unnest(i.indkey) with ordinality k(attnum, ord)
      join pg_attribute a on a.attrelid = i.indrelid and a.attnum = k.attnum
      where i.indrelid = c.oid and i.indisprimary),
    'policies', (select json_agg(json_build_array(p.polcmd, p.polpermissive, array_remove(p.polroles, 0::oid)::text[],
        pg_get_expr(p.polqual, p.polrelid), pg_get_expr(p.polwithcheck, p.polrelid)))
      from pg_policy p where p.polrelid = c.oid),
    'triggers', (select json_agg(json_build_array(tg.tgtype, l.lanname, pg_get_functiondef(pr.oid))) from pg_trigger tg
      join pg_proc pr on pr.oid = tg.tgfoid join pg_language l on l.oid = pr.prolang
      where tg.tgrelid = c.oid and not tg.tgisinternal),
    'rules', (select json_agg(json_build_array(r.ev_type, pg_get_ruledef(r.oid))) from pg_rewrite r
      where r.ev_class = c.oid and r.ev_type <> '1'),
    'defaultCalls', (select json_agg(p.proname) from pg_attrdef d
      join pg_depend dp on dp.classid = 'pg_attrdef'::regclass and dp.objid = d.oid
        and dp.refclassid = 'pg_proc'::regclass
      join pg_proc p on p.oid = dp.refobjid join pg_namespace ns on ns.oid = p.pronamespace
      where d.adrelid = c.oid and ns.nspname not in ('pg_catalog', 'information_schema')),
    'referencedBy', (select json_agg(json_build_array(rn.nspname || '.' || rc.relname,
        (select json_agg(a.attname order by k.ord) from unnest(f.conkey) with ordinality k(attnum, ord)
          join pg_attribute a on a.attrelid = f.conrelid and a.attnum = k.attnum),
        (select json_agg(a.attname order by k.ord) from unnest(f.confkey) with ordinality k(attnum, ord)
          join pg_attribute a on a.attrelid = f.confrelid and a.attnum = k.attnum),
        f.confdeltype, f.confupdtype))
      from pg_constraint f join pg_class rc on rc.oid = f.conrelid join pg_namespace rn on rn.oid = rc.relnamespace
      where f.confrelid = c.oid and f.contype = 'f'),
    'parents', (select json_agg(ps.nspname || '.' || p.relname) from pg_inherits i
      join pg_class p on p.oid = i.inhparent join pg_namespace ps on ps.oid = p.relnamespace where i.inhrelid = c.oid),
    'partitionKey', (select json_agg(distinct a.attname) from pg_depend d
      join pg_attribute a on a.attrelid = d.objid and a.attnum = d.objsubid
      where c.relkind = 'p' and d.classid = 'pg_class'::regclass and d.objid = c.oid and d.objsubid > 0
        and d.refclassid = 'pg_class'::regclass and d.refobjid = c.oid and d.refobjsubid = 0)
  )), '[]') from pg_class c join pg_namespace n on n.oid = c.relnamespace
    where c.relkind in ('r', 'p', 'v', 'm', 'f') and c.relpersistence <> 't'
      and n.nspname not in ('pg_catalog', 'information_schema') and n.nspname !~ '^pg_toast')
)::text as catalog from pg_database d where d.datname = current_database()`
