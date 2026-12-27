export { catalogOf }

import { callsVolatile, union, type Access, type Catalog, type Column, type Table } from '../../../core/catalog.js'
import { tablesChangedBy } from '../../../core/effects.js'
import { namesOf, quote, tablesIn, walk, type Node } from '../../../core/tree.js'
import { foldAscii } from '../../../core/collation.js'
import type { TableSet } from '../../../core/vocabulary.js'
import { assert } from '../../../util/assert.js'
import { SQLITE } from '../dialect.js'
import { SQLITE_CONSTANTS } from '../functions.js'
import { AGGREGATES, Lowering } from '../lower.js'
import { parseSqlite, type Ast } from '../parser.js'
import { CannotLower, variant, writeTarget } from '../ast.js'
import type { CatalogRow } from './query.js'
import {
  definitionOf,
  keysOf,
  wordsAfter,
  wordsOf,
  type Definition,
  type Key,
  declaredCollation,
} from './definitions.js'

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

/** SQLite's names for a column's affinity, with the category its values compare as. One without affinity (`blob`) holds
 *  values of any storage class, which compare by class first. */
const CATEGORIES = { integer: 'N', real: 'N', numeric: 'N', text: 'S', blob: 'X' } as const

/** A column's type name decides its affinity, and `ANY` in a `STRICT` table has none. */
function affinityOf(type: string, strict: boolean): keyof typeof CATEGORIES {
  const t = type.toUpperCase()
  if (strict && t === 'ANY') return 'blob'
  if (t.includes('INT')) return 'integer'
  if (t.includes('CHAR') || t.includes('CLOB') || t.includes('TEXT')) return 'text'
  if (t === '' || t.includes('BLOB')) return 'blob'
  // spellcheck-ignore: `DOUB` is in SQLite's rule
  if (t.includes('REAL') || t.includes('FLOA') || t.includes('DOUB')) return 'real'
  return 'numeric'
}

/** A column's values as the matcher compares them: by its affinity, and for text by its collation. */
function columnOf(
  name: string,
  type: string,
  collation: string | undefined,
  { strict, ...column }: { strict: boolean } & Pick<Column, 'generated' | 'notNull'>,
): Column {
  const affinity = affinityOf(type, strict)
  const isNocase = collation === 'nocase'
  const isText = affinity === 'text'
  return {
    name,
    ...(collation && { collationName: quote(collation) }),
    category: CATEGORIES[affinity],
    type: affinity,
    sqlType: affinity,
    base: ['main', affinity],
    collation: {
      source: 'column',
      orderable: true,
      // `RTRIM` and collations of the app's call different strings equal in ways the matcher doesn't reproduce.
      deterministic: !isText || collation === 'binary' || isNocase,
      ...(isText && isNocase && { foldsAscii: true }),
      casing: 'ascii',
    },
    ...column,
  }
}

/** The catalog the answer of the catalog query tells; `changeLog`: the connections log the rows their statements
 *  change. */
function catalogOf(answer: string, changeLog: boolean): Catalog {
  const row = JSON.parse(answer) as CatalogRow
  const catalog = withoutTables(row, changeLog)
  const { tables } = catalog
  for (const t of row.tables) {
    const definition = t.type === 'view' ? undefined : definitionOf(t.sql)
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
    const keys = row.foreignKeys || !changeLog ? keysOf(t.keys) : []
    addForeignKeys(table, keys, tables)
  }
  for (const [tableName, sql] of row.triggers) {
    const table = tables.get(`main.${foldAscii(tableName)}`)
    if (table) addTrigger(table, sql, catalog)
  }
  return catalog
}

function withoutTables(row: CatalogRow, changeLog: boolean): Catalog {
  const tables = new Map<string, Table>()
  return {
    dialect: SQLITE,
    // `file` is '' for a database in memory or in a temporary file, and `null` on D1, which doesn't tell.
    database: row.file === '' ? undefined : (row.file ?? 'main'),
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
      const named = this.named(table, searchPath)
      return named.length === 1 ? named[0] : undefined
    },
    named: (table) => {
      const found = (!table.schemaname || table.schemaname === 'main') && tables.get(`main.${table.relname}`)
      return found ? [found] : []
    },
    describesSchema: ({ schemaname = 'main', relname }) =>
      schemaname === 'main' && ['sqlite_schema', 'sqlite_master'].includes(relname),
    changeLog,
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
    const columns = key.column && parentColumn && compares ? { column: key.column, parentColumn } : {}
    parent.referencedBy.push({ table: table.id, ...columns, onDelete: key.onDelete, onUpdate: key.onUpdate })
  }
}

/** A table or view as `pragma_table_xinfo` and its `CREATE TABLE` (`definition`, when read) tell. */
function tableOf(t: CatalogRow['tables'][number], definition: Definition | undefined): Table {
  const name = foldAscii(t.name)
  const keys = t.columns.filter(([, , primaryKey]) => primaryKey > 0)
  const columns = t.columns.map(([column, type, primaryKey, hidden, notNull]) => {
    const isRowid = primaryKey === 1 && keys.length === 1 && type.toUpperCase() === 'INTEGER'
    return columnOf(foldAscii(column), type, declaredCollation(definition, foldAscii(column)), {
      // A table whose definition can't be read may be `STRICT`.
      strict: definition?.kind !== 'ordinary' || definition.strict,
      generated: hidden === 2 || hidden === 3,
      notNull: notNull === 1 || (isRowid && definition?.kind === 'ordinary' && !definition.descendingKey),
    })
  })
  return {
    id: `main.${name}`,
    sqlName: `${quote('main')}.${quote(name)}`,
    columns,
    column: new Map(columns.map((c) => [c.name, c])),
    primaryKey: keys.toSorted(([, , a], [, , b]) => a - b).map(([column]) => foldAscii(column)),
    isView: t.type === 'view',
    alsoReads: new Set(),
    alsoWrites: { insert: new Set(), update: new Set(), delete: new Set(), truncate: new Set() },
    referencedBy: [],
    ancestors: [],
    descendants: [],
    partitionKey: new Set(),
    updateChangesOtherColumns: false,
    insertChangesOtherColumns: false,
    conflictReplace: definition?.conflictReplace !== false,
    failKeepsChanges: definition?.conflictFail !== false,
    virtual: t.type === 'shadow' || definition?.kind === 'virtual',
  }
}

/** What `table`'s trigger `sql` writes, and how. */
function addTrigger(table: Table, sql: string, catalog: Catalog): void {
  const { events, written, unlogged } = triggerOf(sql, catalog)
  if (wordsAfter(wordsOf(sql), 'raise').includes('fail')) table.failKeepsChanges = true
  table.alsoUnlogged = union([table.alsoUnlogged ?? new Set(), unlogged])
  for (const write of events) table.alsoWrites[write] = union([table.alsoWrites[write], written])
  if (events.includes('update') && written !== 'all' && written.has(table.id)) table.updateChangesOtherColumns = true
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
    const known = tables.length === found.length
    const alsoReads = known ? new Set(tables.map((t) => t.id)) : 'all'
    return { alsoReads, volatile: callsVolatile(query, catalog), ...(known && { definition: query }) }
  } catch (error) {
    if (error instanceof CannotLower) return { alsoReads: 'all', volatile: true }
    throw error
  }
}

/** The writes that fire a trigger, the tables its statements write, and those of them the change log may not tell
 *  (`Table.alsoUnlogged`): `'all'` when that can't be told. */
function triggerOf(
  sql: string,
  catalog: Catalog,
): { events: ('insert' | 'update' | 'delete')[]; written: TableSet; unlogged: TableSet } {
  const trigger = parseSqlite(sql)?.statements[0]?.CreateTrigger
  const statements = trigger?.statements?.BeginEnd?.statements as Ast[] | undefined
  if (!statements) return { events: ['insert', 'update', 'delete'], written: 'all', unlogged: 'all' }
  const events = (trigger.events as Ast[]).map((e) => variant(e)[0].toLowerCase() as 'insert' | 'update' | 'delete')
  const written = new Set<string>()
  const unlogged = new Set<string>()
  for (const body of statements) {
    if (body.Query) continue
    const target = writeTarget(body)
    const table = target && catalog.find(target, catalog.defaultSearchPath)
    if (!table) return { events, written: 'all', unlogged: 'all' }
    written.add(table.id)
    const replaces = variant(body)[1].or === 'Replace' || table.conflictReplace
    if (replaces || table.virtual) unlogged.add(table.id)
  }
  return {
    events,
    written: tablesChangedBy(
      [...written].map((id) => [id, undefined]),
      catalog,
    ),
    unlogged,
  }
}
