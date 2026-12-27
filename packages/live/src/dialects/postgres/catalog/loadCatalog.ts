export { loadCatalog }

import { getOrCreate } from 'telefunc/__internal'
import {
  accessOf,
  callsVolatile,
  writesOfCalls,
  union,
  type Catalog,
  type Table,
  type Write,
  type Written,
  type Column,
} from '../../../core/catalog.js'
import { tablesChangedBy, WRITES_OF_ANY_KIND } from '../../../core/effects.js'
import { assert } from '../../../util/assert.js'
import { quote, tablesIn, unqualifiedName, walk, type Node, type RangeVar } from '../../../core/tree.js'
import type { TableSet } from '../../../core/vocabulary.js'
import { POSTGRES } from '../dialect.js'
import { postgresConstants } from '../functions.js'
import { loadParser, parseStatements } from '../sql.js'
import { CATALOG_QUERY, type CatalogRow } from './query.js'
import { columnCollation, ownCollation } from './collations.js'
import { statementsOfBody, tablesReadBy, tablesWrittenBy } from './functionBodies.js'
import { callsIn, overloadsOf } from './functionCalls.js'
import { effectsOfFunctions, type Known } from './functionEffects.js'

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

function columnOf(row: CatalogRow['tables'][number]['columns'][number], database: CatalogRow): Column {
  const [name, category, type, sqlType, collation, deterministic, notNull, generated, ...rest] = row
  const [baseSchema, baseName, typmod, collationSchema, provider, locale, element, labels] = rest
  const column: Column = {
    name,
    category,
    type,
    sqlType,
    base: [baseSchema, baseName],
    collation:
      collationSchema === null
        ? ownCollation(database)
        : columnCollation({ provider, locale, deterministic }, database),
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
  if (t.rls) table.policyColumns = columnsUsed(table, parsed)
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

/** The columns of `table` that `policies` use, every one for a whole row, or when they can't be read. */
function columnsUsed(table: Table, policies: (Node[] | null)[]): Set<string> {
  const used = new Set<string>()
  walk(policies, (key, value) => {
    if (key === 'ColumnRef') used.add(unqualifiedName(value.fields))
  })
  const whole = used.has('*') || policies.includes(null)
  return new Set([...table.column.keys()].filter((name) => whole || used.has(name)))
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

/** What a rule writes besides its table: what its `DO ALSO` actions write. Every table for a `DO INSTEAD` rule, whose
 *  write's `RETURNING` becomes the rule's, which a widened one can't match. */
function tablesWrittenByRule(definition: string, catalog: Catalog): TableSet {
  const rule = parseStatements(definition)?.[0]?.RuleStmt
  if (!rule || rule.instead) return 'all'
  const named = (table: RangeVar) => catalog.named(table, catalog.defaultSearchPath)
  return tablesWrittenBy((rule.actions ?? []) as Node[], named, catalog)
}
