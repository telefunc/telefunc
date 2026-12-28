export { catalogOf }

import { callsVolatile, type Access, type Catalog, type Table } from '../../../core/catalog.js'
import { namesOf, tablesIn, walk, type Node } from '../../../core/tree.js'
import { foldAscii } from '../../../core/collation.js'
import type { TableSet } from '../../../core/vocabulary.js'
import { assert } from '../../../util/assert.js'
import { SQLITE } from '../dialect.js'
import { SQLITE_CONSTANTS } from '../functions.js'
import { Lowering } from '../lower.js'
import { parseSqlite } from '../parser.js'
import { AGGREGATES } from '../loweredNodes.js'
import { CannotLower } from '../ast.js'
import type { CatalogRow } from './query.js'
import { definitionOf, keysOf, type Definition, type Key } from './definitions.js'
import { tableOf } from './tableOf.js'
import { addTrigger } from './triggers.js'

/** SQLite's own aggregates, for D1, which doesn't tell its functions and runs none of the app's. */
const BUILT_IN_AGGREGATES = [
  'avg',
  'count',
  'group_concat',
  'string_agg',
  'max',
  'min',
  'sum',
  'total',
  'json_group_array',
  'json_group_object',
  'jsonb_group_array',
  'jsonb_group_object',
]

/** SQLite has no roles: a connection reads every table whole. */
const READABLE: Access = { readable: 'table', rowSecurity: false }

const VOLATILE_FUNCTIONS = ['random', 'randomblob', 'changes', 'total_changes', 'last_insert_rowid', 'date', 'time']
  .concat(['datetime', 'julianday', 'unixepoch', 'strftime', 'timediff', 'current_timestamp', 'current_date'])
  .concat(['current_time'])

/** The catalog the answer of the catalog query tells; `changeLog`: the connections log the rows their statements
 *  change. */
function catalogOf(answer: string, changeLog: boolean): Catalog {
  const row = JSON.parse(answer) as CatalogRow
  const catalog = withoutTables(row, changeLog)
  const { tables } = catalog
  for (const t of row.tables) {
    let definition: Definition | undefined
    if (t.type !== 'view') definition = definitionOf(t.sql)
    const table = tableOf(t, definition)
    tables.set(table.id, table)
    catalog.access.set(table.id, READABLE)
  }
  // Second pass: these name other tables, which must all be known first.
  for (const t of row.tables) {
    const table = tables.get(`main.${foldAscii(t.name)}`)
    assert(table)
    if (t.type === 'view') {
      Object.assign(table, readOfView(t.sql, catalog))
      for (const write of ['insert', 'update', 'delete'] as const) table.alsoWrites[write] = 'all'
    }
    // Foreign keys act only while `PRAGMA foreign_keys` is on. A connection without a change log may turn them on after
    // the catalog loaded: their actions count.
    if (row.foreignKeys || !changeLog) addForeignKeys(table, keysOf(t.keys), tables)
  }
  for (const [tableName, sql] of row.triggers) {
    const table = tables.get(`main.${foldAscii(tableName)}`)
    if (table) addTrigger(table, sql, catalog)
  }
  return catalog
}

/** `Catalog.database`: `file` is '' for a database in memory or in a temporary file, and `null` on D1, which doesn't
 *  tell. */
function databaseOf(file: string | null): string | undefined {
  if (file === '') return undefined
  return file ?? 'main'
}

function withoutTables(row: CatalogRow, changeLog: boolean): Catalog {
  const tables = new Map<string, Table>()
  return {
    dialect: SQLITE,
    database: databaseOf(row.file),
    role: '',
    access: new Map(),
    schemas: new Set(['main']),
    serverVersion: 0,
    constants: SQLITE_CONSTANTS,
    tables,
    functions: new Set(row.functions),
    // They compute a value: none reads a table.
    functionReads: new Map((row.functions ?? []).map((name) => [name, new Set()])),
    writingFunctions: new Set(),
    functionsSettingSession: new Set(),
    calls: calledFunctions,
    volatileFunctions: new Set(VOLATILE_FUNCTIONS),
    // A table-valued function is called in a FROM only.
    setReturningFunctions: new Set(),
    // By the names the lowering calls them, too.
    aggregates: new Set(
      (row.aggregates ?? BUILT_IN_AGGREGATES).flatMap((name) => [name, AGGREGATES.get(name) ?? name]),
    ),
    defaultSearchPath: ['main'],
    snapshotPer: 'transaction',
    domainBases: () => [],
    find(table, searchPath) {
      const [named, ...more] = this.named(table, searchPath)
      if (more.length > 0) return undefined
      return named
    },
    named: (table) => {
      const found = (!table.schemaname || table.schemaname === 'main') && tables.get(`main.${table.relname}`)
      if (!found) return []
      return [found]
    },
    describesSchema: ({ schemaname = 'main', relname }) =>
      schemaname === 'main' && ['sqlite_schema', 'sqlite_master'].includes(relname),
    changeLog,
    schemaVersion: row.schemaVersion?.toString(),
  }
}

/** The functions `node` calls, by their names without a schema. */
function calledFunctions(node: unknown): string[] {
  const called: string[] = []
  walk(node, (key, call) => {
    if (key !== 'FuncCall') return
    const name = namesOf(call.funcname).at(-1)
    assert(name !== undefined)
    called.push(name)
  })
  return called
}

/** Ties `table` to the parent tables its foreign `keys` name. */
function addForeignKeys(table: Table, keys: Key[], tables: Map<string, Table>): void {
  for (const key of keys) {
    const parent = tables.get(`main.${foldAscii(key.parent)}`)
    if (!parent) continue
    const parentColumn = key.column && (key.parentColumn ?? parent.primaryKey[0])
    // A table whose definition can't be read doesn't tell how its keys compare.
    const compares = [table, parent].every((t) => t.columns.every((c) => c.collationName))
    const columns = key.column && parentColumn && compares && { column: key.column, parentColumn }
    parent.referencedBy.push({ table: table.id, ...columns, onDelete: key.onDelete, onUpdate: key.onUpdate })
  }
}

/** What a read of a view also reads (`Table.alsoReads`), whether it calls a volatile function (`Table.volatile`), and
 *  its `SELECT` (`Table.definition`). */
function readOfView(
  sql: string | null,
  catalog: Catalog,
): { alsoReads: TableSet; volatile: boolean; definition?: Node } {
  const parsed = sql && parseSqlite(sql)
  const view = parsed && parsed.statements[0]?.CreateView
  if (!view) return { alsoReads: 'all', volatile: true }
  try {
    const query = new Lowering(sql, parsed).query(view.query)
    const found = tablesIn(query).map((t) => catalog.find(t, catalog.defaultSearchPath))
    const tables = found.filter((t) => t !== undefined)
    const volatile = callsVolatile(query, catalog)
    if (tables.length < found.length) return { alsoReads: 'all', volatile }
    return { alsoReads: new Set(tables.map((t) => t.id)), volatile, definition: query }
  } catch (error) {
    if (error instanceof CannotLower) return { alsoReads: 'all', volatile: true }
    throw error
  }
}
