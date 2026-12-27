export { loadCatalog }

import { parsePlPgSQLSync } from 'libpg-query'
import { getOrCreate } from 'telefunc/__internal'
import {
  accessOf,
  callsVolatile,
  readsOfCalls,
  writesOfCalls,
  union,
  type AccessRow,
  type Catalog,
  type Table,
  type Write,
  type Written,
  type Column,
} from '../../core/catalog.js'
import { tablesChangedBy, WRITES_OF_ANY_KIND } from '../../core/effects.js'
import { assert } from '../../util/assert.js'
import type { Collation } from '../../core/collation.js'
import { names, quote, tablesIn, walk, type Node, type RangeVar } from '../../core/tree.js'
import type { TableSet } from '../../core/vocabulary.js'
import { ACCESS_ROWS, USABLE_SCHEMAS } from './access.js'
import { POSTGRES } from './dialect.js'
import { postgresConstants } from './functions.js'
import { loadParser, parseStatements } from './sql.js'

type CatalogRow = {
  database: string
  role: string
  access: AccessRow[]
  schemas: string[]
  searchPath: string[]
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
    policies: string[] | null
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
  defaults: string | null
  argumentNames: string[] | null
  argumentModes: string[] | null
  inputCount: number
  variadic: boolean
  language: string
  /** Its `CREATE FUNCTION`, in SQL or PL/pgSQL. */
  definition: string | null
  support: SupportFunction[] | null
}
/** An aggregate's support function (`pg_aggregate`); `ownC`: Postgres's own, in C. */
type SupportFunction = { name: string; ownC: boolean; volatile: boolean }

/** A function of the app's, among those of its name a call may mean: its input arguments' names (`''` for one without),
 *  and the expressions of its defaults, those of its last arguments. */
type Overload = { inputs: string[]; defaults: Node[]; variadic: boolean }

/** Whether the function `p`, in language `l`, is one of `Catalog.writingFunctions`. */
const WRITING = `l.lanname not in ('c', 'internal')`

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
  'serverVersion', current_setting('server_version_num')::int,
  'encoding', pg_encoding_to_char(d.encoding),
  'provider', coalesce(to_jsonb(d) ->> 'datlocprovider', 'c'),
  'collate', d.datcollate,
  'locale', coalesce(to_jsonb(d) ->> 'datlocale', to_jsonb(d) ->> 'daticulocale', d.datctype),
  'lowerI', lower('I'),
  'functions', (select coalesce(json_agg(json_build_object('name', p.proname, 'writing', ${WRITING},
      'defaults', pg_get_expr(p.proargdefaults, 0), 'argumentNames', p.proargnames, 'argumentModes', p.proargmodes,
      'inputCount', p.pronargs, 'variadic', p.provariadic <> 0, 'language', l.lanname,
      'definition', case when l.lanname = 'plpgsql' or l.lanname = 'sql' and p.prokind = 'f'
        then pg_get_functiondef(p.oid) end,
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
    'view', case when c.relkind in ('v', 'm') then pg_get_viewdef(c.oid) end,
    'barrier', coalesce(array_to_string(c.reloptions, ',') like '%security_barrier%', false),
    'rls', c.relrowsecurity,
    'columns', (select coalesce(json_agg(json_build_array(a.attname, t.typcategory, t.typname,
        quote_ident(tn.nspname) || '.' || quote_ident(t.typname), coalesce(co.collname, ''),
        coalesce(co.collisdeterministic, true), a.attnotnull, a.attgenerated <> '', bn.nspname, bt.typname,
        case when t.typtype = 'd' then db.typmod else a.atttypmod end, cn.nspname, co.collprovider,
        coalesce(to_jsonb(co) ->> 'colllocale', to_jsonb(co) ->> 'colliculocale', co.collctype),
        (select json_build_array(e.typcategory, e.typname, quote_ident(en.nspname) || '.' || quote_ident(e.typname), en.nspname)
          from pg_type e join pg_namespace en on en.oid = e.typnamespace where bt.typcategory = 'A' and e.oid = bt.typelem),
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
    'policies', (select json_agg(concat_ws(' and ', pg_get_expr(p.polqual, p.polrelid), pg_get_expr(p.polwithcheck, p.polrelid)))
      from pg_policy p where p.polrelid = c.oid),
    'triggers', (select json_agg(json_build_array(tg.tgtype, l.lanname, pg_get_functiondef(pr.oid))) from pg_trigger tg
      join pg_proc pr on pr.oid = tg.tgfoid join pg_language l on l.oid = pr.prolang
      where tg.tgrelid = c.oid and not tg.tgisinternal),
    'rules', (select json_agg(json_build_array(r.ev_type, pg_get_ruledef(r.oid))) from pg_rewrite r
      where r.ev_class = c.oid and r.ev_type <> '1'),
    'defaultCalls', (select json_agg(p.proname) from pg_attrdef d
      join pg_depend dp on dp.classid = 'pg_attrdef'::regclass and dp.objid = d.oid and dp.refclassid = 'pg_proc'::regclass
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
    where c.relkind in ('r', 'p', 'v', 'm', 'f') and n.nspname not in ('pg_catalog', 'information_schema') and n.nspname !~ '^pg_toast')
)::text as catalog from pg_database d where d.datname = current_database()`

// `pg_trigger.tgtype` bits
const TRIGGER_ROW = 1
const TRIGGER_BEFORE = 2
const TRIGGER_INSERT = 4
const TRIGGER_UPDATE = 16
const TRIGGER_EVENTS: [bit: number, write: Write][] = [
  [TRIGGER_INSERT, 'insert'],
  [8, 'delete'],
  [TRIGGER_UPDATE, 'update'],
  [32, 'truncate'],
]
/** `pg_rewrite.ev_type` */
const RULE_EVENTS: Record<string, Write> = { '2': 'update', '3': 'insert', '4': 'delete' }
// `PLpgSQL_expr.parseMode`: a whole statement, an expression, an assignment (`target := value`).
const PARSE_STATEMENT = 0
const PARSE_EXPRESSION = 2

/** A function's or a trigger's statements, parsed, and whether they name every table it reads (`readsNamed`). */
type Body = { statements: Node[]; readsNamed: boolean }

/** Statements a trigger or a function may run that change no table but those their nodes name (`WRITES`): a SQL-standard
 *  body's `RETURN …` returns a value. */
const KNOWN_STATEMENTS = new Set([
  'SelectStmt',
  'InsertStmt',
  'UpdateStmt',
  'DeleteStmt',
  'MergeStmt',
  'NotifyStmt',
  'ReturnStmt',
])
/** The PL/pgSQL statements whose reads are all in the SQL of their expressions (`PLpgSQL_expr`), which `statementsOf()`
 *  reads. A body running any other reads tables its SQL may not name (`Body.readsNamed`): `FETCH` and `MOVE` run the
 *  query of a cursor that may have been opened elsewhere and passed in, and `EXECUTE` and `FOR … IN EXECUTE` build
 *  theirs at run time. */
const READ_PLPGSQL_STATEMENTS = new Set(
  [
    'block',
    'assign',
    'if',
    'case',
    'loop',
    'while',
    'fori',
    'fors',
    'forc',
    'foreach_a',
    'exit',
    'return',
    'return_next',
    'return_query',
    'raise',
    'assert',
    'execsql',
    'getdiag',
    'open',
    'close',
    'perform',
    'call',
    'commit',
    'rollback',
  ].map((kind) => `PLpgSQL_stmt_${kind}`),
)
/** The tables and views of `pg_catalog` holding the schema alone, unlike `pg_stat_user_tables` or `pg_locks`. */
const SCHEMA_TABLES = new Set(
  [
    ['class', 'namespace', 'attribute', 'attrdef', 'type', 'enum', 'range', 'collation', 'description', 'depend'],
    ['index', 'constraint', 'inherits', 'partitioned_table', 'proc', 'aggregate', 'trigger', 'rewrite', 'policy'],
    ['extension', 'language', 'am', 'opclass', 'operator', 'cast', 'database', 'authid', 'auth_members'],
    ['tables', 'views', 'matviews', 'indexes', 'policies', 'rules', 'roles', 'user'],
  ]
    .flat()
    .map((name) => `pg_${name}`),
)

const WRITES = new Set(['InsertStmt', 'UpdateStmt', 'DeleteStmt', 'MergeStmt'])
/** The argument modes (`pg_proc.proargmodes`) of input arguments: `IN`, `INOUT`, `VARIADIC`. */
const INPUT_MODES = new Set(['i', 'b', 'v'])
/** Statements of a function's body that set its session's settings, or run code that may. */
const SETTING_STATEMENTS = new Set(['VariableSetStmt', 'DiscardStmt', 'DoStmt'])

async function loadCatalog(query: (text: string) => Promise<string>): Promise<Catalog> {
  // Function bodies and defaults are parsed below: the parser loads while the query runs.
  const [answer] = await Promise.all([query(CATALOG_QUERY), loadParser()])
  const row = JSON.parse(answer) as CatalogRow
  const tables = new Map<string, Table>()
  const byName = new Map<string, Table[]>()
  const anySchema = (table: RangeVar): Table[] => {
    if (!table.schemaname) return byName.get(table.relname) ?? []
    const found = tables.get(`${table.schemaname}.${table.relname}`)
    return found ? [found] : []
  }
  const { overloads, unreadDefaults } = overloadsOf(row.functions)
  // Defaults that don't parse may call anything.
  const writingFunctions = new Set([...row.functions.filter((f) => f.writing).map((f) => f.name), ...unreadDefaults])
  /** `called`, with the functions the defaults of any of their overloads call: their calls aren't known. */
  const withDefaultCalls = (called: string[]): string[] => {
    const defaults: Node[] = []
    for (const name of called) for (const overload of overloads.get(name) ?? []) defaults.push(...overload.defaults)
    return [...called, ...callsIn(defaults, overloads)]
  }
  const domains = new Map<string, { schema: string; base: readonly [string, string] }[]>()
  for (const [schema, name, baseSchema, baseName] of row.domains)
    getOrCreate(domains, name, () => []).push({ schema, base: [baseSchema, baseName] })
  const functionReads = new Map<string, TableSet>()
  const functionWrites = new Map<string, TableSet>()
  const catalog: Catalog = {
    dialect: POSTGRES,
    database: row.database,
    role: row.role,
    access: accessOf(row.access),
    schemas: new Set(row.schemas),
    serverVersion: row.serverVersion,
    constants: postgresConstants(ownCollation(row)),
    tables,
    functions: new Set(row.functions.map((f) => f.name)),
    writingFunctions,
    functionReads,
    functionWrites,
    functionsSettingSession: new Set(),
    calls(node) {
      return callsIn(node, overloads)
    },
    // An aggregate is as volatile as its support functions: Postgres records every one as immutable.
    volatileFunctions: new Set([
      ...row.volatileFunctions,
      ...row.functions.filter((f) => f.support?.some((s) => s.volatile)).map((f) => f.name),
      ...unreadDefaults,
    ]),
    setReturningFunctions: new Set(row.setReturningFunctions),
    aggregates: new Set(row.aggregates),
    defaultSearchPath: row.searchPath,
    domainBases(typeNames) {
      const [first, second] = typeNames
      const schema = second === undefined ? undefined : first
      const name = second ?? first
      assert(name !== undefined)
      return (domains.get(name) ?? []).filter((d) => schema === undefined || d.schema === schema).map((d) => d.base)
    },
    find(table, searchPath) {
      const named = this.named(table, searchPath)
      return named.length === 1 ? named[0] : undefined
    },
    named(table, searchPath) {
      const inPath = searchPath?.map((schema) => tables.get(`${schema}.${table.relname}`)).find(Boolean)
      return table.schemaname || !inPath ? anySchema(table) : [inPath]
    },
    describesSchema({ schemaname = 'pg_catalog', relname }) {
      if (schemaname === 'information_schema') return true
      return schemaname === 'pg_catalog' && SCHEMA_TABLES.has(relname)
    },
  }
  for (const t of row.tables) {
    const table = tableOf(t, row)
    tables.set(table.id, table)
    getOrCreate(byName, t.name, () => []).push(table)
  }
  // Second pass: these name other tables, which must all be known first. A function's body resolves names by the
  // `search_path` of the session that calls it: any schema's table may be meant.
  const known: Known = { reads: functionReads, writes: functionWrites, named: anySchema, catalog, unreadDefaults }
  catalog.functionsSettingSession = effectsOfFunctions(row.functions, known)
  for (const t of row.tables) {
    const table = tables.get(`${t.schema}.${t.name}`)
    assert(table)
    const { alsoWrites } = table
    for (const [write, written] of triggerAndRuleWrites(t, anySchema, catalog))
      alsoWrites[write] = union([alsoWrites[write], written])
    const defaultsWrite = withDefaultCalls(t.defaultCalls ?? [])
      .filter((name) => catalog.writingFunctions.has(name))
      .map((name) => functionWrites.get(name) ?? 'all')
    alsoWrites.insert = union([alsoWrites.insert, ...defaultsWrite])
    alsoWrites.update = union([alsoWrites.update, ...defaultsWrite])
    // A write to a view writes its tables, or what its rules and `INSTEAD OF` triggers write.
    if (t.view) for (const write of WRITES_OF_ANY_KIND) alsoWrites[write] = 'all'
  }
  inherit(row.tables, tables)
  // A function's writes change what writing those tables changes, as a write of the app's does: what their triggers and
  // rules write, and the rows their foreign keys' actions change. The views and policies calling one write that too.
  for (const [name, written] of functionWrites) {
    if (written === 'all') continue
    const changes: Written[] = [...written].map((id) => [id, undefined])
    functionWrites.set(name, tablesChangedBy(changes, catalog))
  }
  for (const t of row.tables) {
    const table = tables.get(`${t.schema}.${t.name}`)
    assert(table)
    addViewAndPolicyReads(table, t, catalog, tables)
  }
  return catalog
}

/** The mode of argument `i`: `proargmodes` has one for each name. */
function modeAt(modes: string[], i: number): string {
  const mode = modes[i]
  assert(mode !== undefined)
  return mode
}

/** Each function's overloads, by name, and the functions whose defaults don't parse: a call of one may run
 *  anything. */
function overloadsOf(functions: FunctionRow[]): {
  overloads: Map<string, Overload[]>
  unreadDefaults: Set<string>
} {
  const unreadDefaults = new Set<string>()
  const overloads = new Map<string, Overload[]>()
  for (const { name, argumentNames, argumentModes, inputCount, variadic, ...row } of functions) {
    const parsed = row.defaults === null ? [] : parseStatements(`SELECT ${row.defaults}`)
    if (!parsed) unreadDefaults.add(name)
    const defaults = ((parsed?.[0]?.SelectStmt.targetList ?? []) as Node[]).map((target) => target.ResTarget.val)
    const inputs = argumentNames
      ? argumentNames.filter((_, i) => !argumentModes || INPUT_MODES.has(modeAt(argumentModes, i)))
      : Array<string>(inputCount).fill('')
    getOrCreate(overloads, name, () => []).push({ inputs, defaults, variadic })
  }
  return { overloads, unreadDefaults }
}

function columnOf(row: CatalogRow['tables'][number]['columns'][number], database: CatalogRow): Column {
  const [name, category, type, sqlType, collation, deterministic, notNull, generated, ...rest] = row
  const [baseSchema, baseName, typmod, collationSchema, provider, locale, element, labels] = rest
  const isDefault = collationSchema === null || provider === 'd'
  const column: Column = {
    name,
    category,
    type,
    sqlType,
    base: [baseSchema, baseName],
    collation: isDefault
      ? { ...ownCollation(database), deterministic }
      : {
          source: 'implicit',
          orderable: provider === 'b' || C_LOCALES.has(locale ?? ''),
          deterministic,
          casing: casingOf(locale ?? '', provider, database),
        },
    notNull,
    generated,
  }
  // A `char(n)`'s modifier is `n` plus a 4-byte header.
  if (baseName === 'bpchar' && typmod >= 4) column.charLength = typmod - 4
  if (collationSchema !== null) column.collationName = `${quote(collationSchema)}.${quote(collation)}`
  if (labels) column.labels = labels
  if (element) {
    const [category, type, sqlType, schema] = element
    column.element = { ...column, category, type, sqlType, base: [schema, type] }
  }
  return column
}

/** The database's own collation. */
function ownCollation(database: CatalogRow): Collation {
  const { provider, collate, locale, lowerI } = database
  const orderable = provider === 'b' || (provider === 'c' && C_LOCALES.has(collate))
  const casing = lowerI === 'ı' ? 'tr' : casingOf(locale, provider, database)
  return { source: 'default', orderable, deterministic: true, casing }
}

/** The locales that order texts by their bytes, and change the case of ASCII letters only. */
const C_LOCALES = new Set(['C', 'POSIX'])
/** Those in which the lower case of `I` is `ı`: Turkish and Azerbaijani, and those glibc and Windows derive from them. */
const TURKISH = /^(az|crh|ku|tr|tt|turkish)/i
const LITHUANIAN = /^lt/i

/** `Collation.casing` of a locale. */
function casingOf(locale: string, provider: string | null, { encoding }: CatalogRow): Collation['casing'] {
  if (C_LOCALES.has(locale)) return 'ascii'
  // Other encodings change each byte's case.
  if (encoding !== 'UTF8') return undefined
  // Not every C library has them.
  if (TURKISH.test(locale)) return provider === 'i' ? 'tr' : undefined
  return provider === 'i' && LITHUANIAN.test(locale) ? 'lt' : 'en'
}

/** A table or view as the catalog query tells it, before what names other tables (`loadCatalog()`'s second pass). */
function tableOf(t: CatalogRow['tables'][number], database: CatalogRow): Table {
  const columns = t.columns.map((column) => columnOf(column, database))
  /** Whether a `BEFORE` row trigger on `event` may change the row. */
  const changesRow = (event: number) =>
    (t.triggers ?? []).some(
      ([type]) => (type & TRIGGER_ROW) !== 0 && (type & TRIGGER_BEFORE) !== 0 && (type & event) !== 0,
    )
  return {
    id: `${t.schema}.${t.name}`,
    sqlName: `${quote(t.schema)}.${quote(t.name)}`,
    columns,
    column: new Map(columns.map((c) => [c.name, c])),
    primaryKey: t.primaryKey ?? [],
    isView: t.view !== null,
    alsoReads: new Set(),
    alsoWrites: { insert: new Set(), update: new Set(), delete: new Set(), truncate: new Set() },
    referencedBy: (t.referencedBy ?? []).map(([table, columns, parentColumns, onDelete, onUpdate]) => ({
      table,
      ...(columns.length === 1 ? { column: columns[0], parentColumn: parentColumns[0] } : {}),
      onDelete,
      onUpdate,
    })),
    ancestors: [],
    descendants: [],
    partitionKey: new Set(t.partitionKey ?? []),
    updateChangesOtherColumns: changesRow(TRIGGER_UPDATE),
    insertChangesOtherColumns: changesRow(TRIGGER_INSERT),
  }
}

/** What `t`'s triggers and rules write, by the write firing them. */
function triggerAndRuleWrites(
  t: CatalogRow['tables'][number],
  anySchema: (table: RangeVar) => Table[],
  catalog: Catalog,
): [Write, TableSet][] {
  const writes: [Write, TableSet][] = []
  for (const [type, language, definition] of t.triggers ?? []) {
    // A trigger resolves names with the `search_path` of the session that fires it: any schema's table may be meant.
    const statements = statementsOfBody(language, definition)?.statements ?? null
    const written = tablesWrittenBy(statements, anySchema, catalog)
    for (const [bit, write] of TRIGGER_EVENTS) if (type & bit) writes.push([write, written])
  }
  for (const [event, definition] of t.rules ?? []) {
    // The query leaves out `SELECT` rules, a view's.
    const write = RULE_EVENTS[event]
    assert(write)
    // Printed for the loading session: its `search_path` resolves them.
    writes.push([write, tablesWrittenByRule(definition, catalog)])
  }
  return writes
}

/** What reading `table` reads besides it, calls and writes: through its view's query, or its row level security
 *  policies. */
function addViewAndPolicyReads(
  table: Table,
  t: CatalogRow['tables'][number],
  catalog: Catalog,
  tables: Map<string, Table>,
): void {
  const reads: string[] = []
  if (t.view) reads.push(t.view)
  if (t.rls) for (const policy of t.policies ?? []) reads.push(`select 1 where ${policy}`)
  // Printed for the loading session: its `search_path` resolves them.
  const parsed = reads.map((sql) => parseStatements(sql))
  const named = (t: RangeVar) => catalog.named(t, catalog.defaultSearchPath)
  table.alsoReads = union(parsed.map((statements) => tablesReadBy(statements, named, catalog)))
  table.volatile = parsed.some((statements) => !statements || callsVolatile(statements, catalog))
  const writes = union(parsed.map((statements) => (statements ? writesOfCalls(statements, catalog) : 'all')))
  if (writes === 'all' || writes.size > 0) table.writes = writes
  const [view] = parsed
  if (t.view && !t.barrier && view !== undefined) table.definition = qualified(view, catalog.defaultSearchPath, tables)
}

/** A view's statements as one `SELECT` whose tables are all qualified by the schema the loading session's `search_path`
 *  finds them in (`Table.definition`); `undefined` when one isn't a known table. */
function qualified(
  statements: Node[] | null,
  searchPath: readonly string[],
  tables: Map<string, Table>,
): Node | undefined {
  const [statement, ...more] = statements ?? []
  const select = more.length === 0 ? statement?.SelectStmt : undefined
  if (!select) return undefined
  // Printed for the loading session: its `search_path` finds the tables it doesn't qualify.
  for (const table of tablesIn(select)) {
    table.schemaname ??= searchPath.find((schema) => tables.has(`${schema}.${table.relname}`))
    if (!tables.has(`${table.schemaname}.${table.relname}`)) return undefined
  }
  return select
}

/** Fills in each table's `ancestors` and `descendants` from its parents (`pg_inherits`), and gives each table what writing
 *  its descendants changes besides their rows: a write to it reaches theirs. */
function inherit(rows: CatalogRow['tables'], tables: Map<string, Table>): void {
  const parentsOf = new Map(rows.map((t) => [`${t.schema}.${t.name}`, t.parents ?? []]))
  /** Adds the ancestors of `table` reached through the parents of `child`, the last parent first. */
  const addAncestors = (table: Table, child: Table): void => {
    const parents = parentsOf.get(child.id)
    assert(parents)
    for (const id of parents.toReversed()) {
      const ancestor = tables.get(id)
      if (!ancestor || table.ancestors.includes(ancestor.id)) continue
      table.ancestors.push(ancestor.id)
      ancestor.descendants.push(table.id)
      addAncestors(table, ancestor)
    }
  }
  for (const table of tables.values()) addAncestors(table, table)
  for (const table of tables.values()) {
    // A partitioned table's foreign keys are copied to its partitions: each counts once.
    const keys = new Map(table.referencedBy.map((key) => [JSON.stringify(key), key]))
    for (const id of table.descendants) {
      const descendant = tables.get(id)
      assert(descendant)
      for (const write of WRITES_OF_ANY_KIND)
        table.alsoWrites[write] = union([table.alsoWrites[write], descendant.alsoWrites[write]])
      for (const key of descendant.referencedBy) keys.set(JSON.stringify(key), key)
      if (descendant.updateChangesOtherColumns) table.updateChangesOtherColumns = true
      if (descendant.insertChangesOtherColumns) table.insertChangesOtherColumns = true
      for (const column of descendant.partitionKey) table.partitionKey.add(column)
    }
    table.referencedBy = [...keys.values()]
  }
}

/** Fills in what a call of each function of the app's reads and writes (`Known`), and returns which may set their
 *  session's settings: what their bodies do in SQL or PL/pgSQL, with what the functions they call do,
 *  grown until no call adds a table; any table for another language, or written for defaults that don't parse. An
 *  aggregate does what its support functions do, as Postgres records every aggregate as written in C. */
function effectsOfFunctions(functions: FunctionRow[], known: Known): Set<string> {
  // Parsed once: each pass walks them again.
  const bodies = functions.map(({ name, writing, language, definition, support }): Parsed => {
    let body: Body | null = null
    if (definition !== null) body = language === 'sql' ? bodyOf(definition) : statementsOfBody('plpgsql', definition)
    return { name, writing, body, support }
  })
  for (const { name } of bodies) {
    known.reads.set(name, new Set())
    known.writes.set(name, new Set())
  }
  for (let grew = true; grew; ) {
    grew = false
    for (const parsed of bodies) {
      if (grown(known.reads, parsed.name, readByCall(parsed, known))) grew = true
      if (grown(known.writes, parsed.name, writtenByCall(parsed, known))) {
        known.catalog.writingFunctions.add(parsed.name)
        grew = true
      }
    }
  }
  return functionsSettingSession(bodies, known.unreadDefaults, known.catalog)
}

/** What the functions of the app's read and write so far, by name (`Catalog.functionReads`, `functionWrites`); `named`,
 *  the tables a name in their bodies may mean; `unreadDefaults`, those whose defaults don't parse. */
type Known = {
  reads: Map<string, TableSet>
  writes: Map<string, TableSet>
  named: (table: RangeVar) => Table[]
  catalog: Catalog
  unreadDefaults: ReadonlySet<string>
}

/** What a call of a function reads, given what the functions it calls read so far. */
function readByCall({ body, support }: Parsed, { reads, named, catalog }: Known): TableSet {
  return support ? readBySupport(support, reads) : tablesReadByBody(body, named, catalog)
}

/** What a call of a function writes, given what the functions it calls write so far. */
function writtenByCall({ name, writing, body, support }: Parsed, known: Known): TableSet {
  const { writes, named, catalog } = known
  if (known.unreadDefaults.has(name)) return 'all'
  if (support) return writtenBySupport(support, catalog, writes)
  return writing ? tablesWrittenBy(body?.statements ?? null, named, catalog) : new Set()
}

/** A function of the app's, its body parsed (`effectsOfFunctions()`). */
type Parsed = {
  name: string
  writing: boolean
  body: Body | null
  support: SupportFunction[] | null
}

/** The functions whose call may set their session's settings (`Catalog.functionsSettingSession`): a writing one whose
 *  body does or can't be read, or whose defaults don't parse, and one calling such a function. An aggregate calls its
 *  support functions; in C, a function computes a value (`Catalog.writingFunctions`). */
function functionsSettingSession(
  bodies: readonly Parsed[],
  unreadDefaults: ReadonlySet<string>,
  catalog: Catalog,
): Set<string> {
  const settingSession = new Set<string>()
  /** The functions each of the others calls, by name. */
  const calls = new Map<string, string[]>()
  for (const { name, writing, body, support } of bodies) {
    let called: string[] | undefined
    if (support) called = support.filter((s) => !s.ownC).map((s) => s.name)
    else if (writing && body && !unreadDefaults.has(name) && !setsSettings(body.statements))
      called = catalog.calls(body.statements)
    if (called) {
      const bucket = getOrCreate(calls, name, () => [])
      for (const each of called) bucket.push(each)
    } else if (writing) settingSession.add(name)
  }
  for (let grew = true; grew; ) {
    grew = false
    for (const [name, called] of calls) {
      if (settingSession.has(name) || !called.some((other) => settingSession.has(other))) continue
      settingSession.add(name)
      grew = true
    }
  }
  return settingSession
}

/** Whether `statements` may set their session's settings: `SET`, `RESET`, `DISCARD`, `set_config()`, or code run as
 *  `DO`. */
function setsSettings(statements: Node[]): boolean {
  let sets = false
  walk(statements, (key, value) => {
    if (SETTING_STATEMENTS.has(key) || (key === 'FuncCall' && names(value.funcname).at(-1) === 'set_config'))
      sets = true
  })
  return sets
}

/** Adds `tables` to the tables `sets` holds for `name`: whether they grew. */
function grown(sets: Map<string, TableSet>, name: string, tables: TableSet): boolean {
  const before = sets.get(name)
  assert(before)
  const after = union([before, tables])
  if (after === before || (after !== 'all' && before !== 'all' && after.size === before.size)) return false
  sets.set(name, after)
  return true
}

/** What an aggregate's support functions of the app's read: Postgres's own C functions read nothing. */
function readBySupport(support: SupportFunction[], reads: Map<string, TableSet>): TableSet {
  return union(support.map((s) => (s.ownC ? new Set<string>() : (reads.get(s.name) ?? 'all'))))
}

/** What an aggregate's support functions of the app's write. */
function writtenBySupport(support: SupportFunction[], catalog: Catalog, writes: Map<string, TableSet>): TableSet {
  const writers = support.filter((s) => !s.ownC && catalog.writingFunctions.has(s.name))
  return union(writers.map((s) => writes.get(s.name) ?? 'all'))
}

/** What a rule writes besides its table: what its `DO ALSO` actions write. Every table for a `DO INSTEAD` rule, whose
 *  write's `RETURNING` becomes the rule's, which a widened one can't match. */
function tablesWrittenByRule(definition: string, catalog: Catalog): TableSet {
  const rule = parseStatements(definition)?.[0]?.RuleStmt
  if (!rule || rule.instead) return 'all'
  const named = (table: RangeVar) => catalog.named(table, catalog.defaultSearchPath)
  return tablesWrittenBy((rule.actions ?? []) as Node[], named, catalog)
}

/** The statements of a SQL function's `CREATE FUNCTION`: its SQL-standard body (`RETURN …`, `BEGIN ATOMIC …`), or
 *  those of its `AS` text. */
function bodyOf(definition: string): Body | null {
  const create = parseStatements(definition)?.[0]?.CreateFunctionStmt
  if (!create) return null
  const body = create.sql_body
  // `BEGIN ATOMIC`'s statements are in a list in a list.
  if (body)
    return {
      statements: body.List ? (body.List.items as Node[]).flatMap((list) => list.List.items ?? []) : [body],
      readsNamed: true,
    }
  const as = ((create.options ?? []) as Node[]).find((option) => option.DefElem.defname === 'as')
  const source = as?.DefElem.arg.List.items[0]?.String?.sval
  const statements = typeof source === 'string' ? parseStatements(source) : null
  return statements && { statements, readsNamed: true }
}

/** The functions called below `node`, with those the defaults of the arguments they leave out call, theirs too. */
function callsIn(node: unknown, overloads: Map<string, Overload[]>, walked = new Set<Node>()): string[] {
  const called: string[] = []
  walk(node, (key, call) => {
    if (key !== 'FuncCall') return
    const name = names(call.funcname).at(-1)
    assert(name !== undefined)
    called.push(name)
    for (const fallback of defaultsEvaluated(call, overloads.get(name) ?? [])) {
      if (walked.has(fallback)) continue
      walked.add(fallback)
      called.push(...callsIn(fallback, overloads, walked))
    }
  })
  return called
}

/** The defaults `call` evaluates: those of the arguments it leaves out, when one overload of its name takes its
 *  arguments and none is variadic; otherwise those of every overload, as the one it calls isn't known. */
function defaultsEvaluated(call: Node, overloads: Overload[]): Node[] {
  const args = (call.args ?? []) as Node[]
  const named = args.flatMap((arg) => (arg.NamedArgExpr ? [arg.NamedArgExpr.name as string] : []))
  const positional = args.length - named.length
  const taking = overloads.filter((overload) => takes(overload, positional, named))
  if (call.func_variadic || overloads.some((overload) => overload.variadic) || taking.length !== 1)
    return overloads.flatMap((overload) => overload.defaults)
  const [overload] = taking
  assert(overload)
  const { inputs, defaults } = overload
  const firstDefault = inputs.length - defaults.length
  return defaults.filter((_, i) => {
    const input = inputs[firstDefault + i]
    assert(input !== undefined)
    return firstDefault + i >= positional && !named.includes(input)
  })
}

/** Whether `overload` takes `positional` arguments followed by `named` ones: each named one is an argument after the
 *  positional ones, and every argument without a default is given. */
function takes({ inputs, defaults }: Overload, positional: number, named: string[]): boolean {
  if (positional > inputs.length || named.some((name) => inputs.indexOf(name) < positional)) return false
  return inputs.every((name, i) => i < positional || i >= inputs.length - defaults.length || named.includes(name))
}

/** The tables `statements` read: those they name, each name resolved by `named`, and those the app's functions they
 *  call read. */
function tablesReadBy(statements: Node[] | null, named: (table: RangeVar) => Table[], catalog: Catalog): TableSet {
  if (!statements) return 'all'
  const tables = new Set(tablesIn(statements).flatMap((table) => named(table).map((found) => found.id)))
  return union([tables, readsOfCalls(statements, catalog)])
}

/** `tablesReadBy()` a function's `body`. Every table when that can't be told: it doesn't parse, reads tables its SQL may
 *  not name, or names a table the catalog doesn't know (or a `WITH` query's name). */
function tablesReadByBody(body: Body | null, named: (table: RangeVar) => Table[], catalog: Catalog): TableSet {
  if (!body?.readsNamed || tablesIn(body.statements).some((table) => named(table).length === 0)) return 'all'
  return tablesReadBy(body.statements, named, catalog)
}

/**
 * The statements a function in `language` runs, a trigger's or one of the app's, by its `CREATE FUNCTION` (`definition`),
 * parsed. `null`, every table to `tablesReadByBody()` and `tablesWrittenBy()`, when they can't be told: it runs SQL built
 * at run time, isn't written in PL/pgSQL, or one of its statements doesn't parse.
 */
function statementsOfBody(language: string, definition: string): Body | null {
  const shown = language === 'plpgsql' ? statementsOf(definition) : null
  if (!shown) return null
  const parsed = shown.sql.map((sql) => parseStatements(sql))
  return parsed.includes(null) ? null : { statements: (parsed as Node[][]).flat(), readsNamed: shown.readsNamed }
}

/** The target of a PL/pgSQL assignment, `name :=` or `name =`. */
const ASSIGNED = /^[^:=]*:?=/

/** The SQL a PL/pgSQL function runs, every expression as a `SELECT`, from its `CREATE FUNCTION`, whose signature
 *  declares its parameters, its result columns and how it returns, and whether it names every table the function reads
 *  (`READ_PLPGSQL_STATEMENTS`). `null` when it runs SQL built at run time. */
function statementsOf(definition: string): { sql: string[]; readsNamed: boolean } | null {
  let parsed: unknown
  try {
    parsed = parsePlPgSQLSync(definition)
  } catch {
    return null
  }
  const statements: string[] = []
  let dynamic = false
  let readsNamed = true
  walk(parsed, (key, value) => {
    if (key === 'PLpgSQL_stmt_dynexecute' || key === 'PLpgSQL_stmt_dynfors' || key === 'dynquery') dynamic = true
    if (key.startsWith('PLpgSQL_stmt_') && !READ_PLPGSQL_STATEMENTS.has(key)) readsNamed = false
    if (key !== 'PLpgSQL_expr') return
    const { query, parseMode } = value as { query: string; parseMode: number }
    if (parseMode === PARSE_STATEMENT) statements.push(query)
    else statements.push(`SELECT ${parseMode === PARSE_EXPRESSION ? query : query.replace(ASSIGNED, '')}`)
  })
  return dynamic ? null : { sql: statements, readsNamed }
}

/** Whether `tablesWrittenBy()` knows what a statement of this kind writes. */
function isKnownStatement(statement: Node): boolean {
  return Object.keys(statement).some((kind) => KNOWN_STATEMENTS.has(kind))
}

/**
 * The tables `statements` write, with what the writing functions they call write (`writesOfCalls()`). Every table when
 * that can't be told: they don't parse, one is other than a query, a write or `NOTIFY`, writes a table the catalog doesn't
 * know, or calls one of `Catalog.writingFunctions` whose writes `Catalog.functionWrites` doesn't hold.
 */
function tablesWrittenBy(statements: Node[] | null, named: (table: RangeVar) => Table[], catalog: Catalog): TableSet {
  if (!statements || !statements.every(isKnownStatement)) return 'all'
  const written: Table[][] = []
  walk(statements, (key, value) => {
    if (WRITES.has(key)) written.push(named(value.relation))
  })
  if (written.some((tables) => tables.length === 0)) return 'all'
  return union([new Set(written.flat().map((table) => table.id)), writesOfCalls(statements, catalog)])
}
