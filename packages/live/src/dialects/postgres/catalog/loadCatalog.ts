export { loadCatalog }

import { callsVolatile, writesOfCalls, union, type Catalog, type Table, type Written } from '../../../core/catalog.js'
import { tablesChangedBy, WRITES_OF_ANY_KIND } from '../../../core/effects.js'
import { assert } from '../../../util/assert.js'
import { tablesIn, unqualifiedName, walk, type Node, type RangeVar } from '../../../core/tree.js'
import { loadParser, parseStatements } from '../sql.js'
import { CATALOG_QUERY, type CatalogRow } from './query.js'
import { tablesReadBy } from './functionBodies.js'
import { effectsOfFunctions, type Known } from './functionEffects.js'
import { catalogOf, type CatalogStart } from './catalogOf.js'
import { rowSecurityOf } from './rowSecurity.js'
import { triggerAndRuleWrites } from './triggers.js'

async function loadCatalog(query: (text: string) => Promise<string>): Promise<Catalog> {
  // Function bodies and defaults are parsed below: the parser loads while the query runs.
  const [answer] = await Promise.all([query(CATALOG_QUERY), loadParser()])
  const row = JSON.parse(answer) as CatalogRow
  const { catalog, anySchema, functions } = catalogOf(row)
  // These name other tables, which must all be known first. A function's body resolves names by the `search_path` of
  // the session that calls it: any schema's table may be meant.
  const { reads, writes, unreadDefaults } = functions
  const known: Known = { reads, writes, named: anySchema, catalog, unreadDefaults }
  const { settingSession, ofSession } = effectsOfFunctions(row.functions, known)
  catalog.functionsSettingSession = settingSession
  catalog.sessionFunctions = ofSession
  for (const t of row.tables) addWrites(t, { catalog, anySchema, functions })
  inherit(row.tables, catalog.tables)
  // A function's writes change what writing those tables changes, as a write of the app's does: what their triggers and
  // rules write, and the rows their foreign keys' actions change. The views and policies calling one write that too.
  for (const [name, written] of writes) {
    if (written === 'all') continue
    const changes: Written[] = [...written].map((id) => [id, undefined])
    writes.set(name, tablesChangedBy(changes, catalog))
  }
  for (const t of row.tables) addViewAndPolicyReads(tableNamed(t, catalog), t, catalog, catalog.tables)
  return catalog
}

function tableNamed(t: CatalogRow['tables'][number], catalog: Catalog): Table {
  const table = catalog.tables.get(`${t.schema}.${t.name}`)
  assert(table)
  return table
}

/** Adds to `t`'s table what a write to it writes besides: through its triggers, its rules and its columns' defaults. */
function addWrites(t: CatalogRow['tables'][number], { catalog, anySchema, functions }: CatalogStart): void {
  const { alsoWrites } = tableNamed(t, catalog)
  for (const [write, written] of triggerAndRuleWrites(t, anySchema, catalog))
    alsoWrites[write] = union([alsoWrites[write], written])
  const defaultsWrite = functions
    .withDefaultCalls(t.defaultCalls ?? [])
    .filter((name) => catalog.writingFunctions.has(name))
    .map((name) => functions.writes.get(name) ?? 'all')
  alsoWrites.insert = union([alsoWrites.insert, ...defaultsWrite])
  alsoWrites.update = union([alsoWrites.update, ...defaultsWrite])
  // A write to a view writes its tables, or what its rules and `INSTEAD OF` triggers write.
  if (t.view) for (const write of WRITES_OF_ANY_KIND) alsoWrites[write] = 'all'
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
  for (const [, , , using, withCheck] of (t.rls && t.policies) || [])
    for (const condition of [using, withCheck]) if (condition !== null) reads.push(`select 1 where ${condition}`)
  // Printed for the loading session: its `search_path` resolves them.
  const parsed = reads.map((sql) => parseStatements(sql))
  const named = (t: RangeVar) => catalog.named(t, catalog.defaultSearchPath)
  table.alsoReads = union(parsed.map((statements) => tablesReadBy(statements, named, catalog)))
  table.volatile = parsed.some((statements) => !statements || callsVolatile(statements, catalog))
  const writesOf = (statements: Node[] | null) => {
    if (!statements) return 'all'
    return writesOfCalls(statements, catalog)
  }
  const writes = union(parsed.map(writesOf))
  if (writes === 'all' || writes.size > 0) table.writes = writes
  const [view] = parsed
  if (t.rls) {
    table.policyColumns = columnsUsed(table, parsed)
    table.rowSecurity = rowSecurityOf(t, table)
  }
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
  const select = statement?.SelectStmt
  if (!select || more.length > 0) return undefined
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
