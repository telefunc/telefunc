export { catalogQuery, catalogOf, changeLogSetup, CHANGE_LOG_TRIGGERS, CHANGE_COUNT, READ_CHANGES, changesOfLog }

import type { Access, Catalog, Table, Column } from '../../core/catalog.js'
import { callsVolatile, union } from '../../core/catalog.js'
import { tablesChangedBy } from '../../core/effects.js'
import { names, quote, sqlString, tablesIn, walk, type Node } from '../../core/tree.js'
import { foldAscii } from '../../core/collation.js'
import { rowOf, type Change, type Rows, type TableSet } from '../../core/vocabulary.js'
import { assert } from '../../util/assert.js'
import { SQLITE, tokensOf } from './dialect.js'
import { SQLITE_CONSTANTS } from './functions.js'
import { AGGREGATES, CannotLower, identifier, Lowering, objectName, variant, writeTarget } from './lower.js'
import { parseSqlite, type Ast } from './parser.js'

type CatalogRow = {
  file: string | null
  foreignKeys: number
  tables: {
    name: string
    type: 'table' | 'view'
    sql: string | null
    /** `hidden`: `pragma_table_xinfo`'s, 2 or 3 for a generated column. */
    columns: [name: string, type: string, primaryKey: number, hidden: number, notNull: number][]
    keys: [
      id: number,
      parent: string,
      column: string,
      parentColumn: string | null,
      onUpdate: string,
      onDelete: string,
    ][]
  }[]
  triggers: [table: string, sql: string][]
  /** Aggregate and window functions: a window-only one (`row_number()`) is never called without `OVER`. `null` on D1. */
  aggregates: string[] | null
  /** The app's own functions, but `like()`, which `PRAGMA case_sensitive_like` replaces. `null` on D1, which has none. */
  functions: string[] | null
}

const TABLES = `json((select json_group_array(json_object('name', m.name, 'type', m.type, 'sql', m.sql,
    'columns', json((select json_group_array(json_array(c.name, c.type, c.pk, c.hidden, c."notnull")) from pragma_table_xinfo(m.name) c where c.hidden <> 1)),
    'keys', json((select json_group_array(json_array(f.id, f."table", f."from", f."to", f.on_update, f.on_delete)) from pragma_foreign_key_list(m.name) f))))
  from sqlite_schema m where m.type in ('table', 'view') and m.name not like 'sqlite\\_%' escape '\\' and m.name not like '\\_cf\\_%' escape '\\'))`

/** One query answering everything the catalog needs; `introspects`: the database answers `pragma_database_list` and
 *  `pragma_function_list`, which D1 refuses. A subquery's JSON is embedded through `json()`: SQLite 3.54 embeds it as a
 *  string otherwise. */
const catalogQuery = (introspects: boolean) => `select json_object(
  'file', ${introspects ? `(select file from pragma_database_list where name = 'main')` : 'null'},
  'foreignKeys', (select foreign_keys from pragma_foreign_keys),
  'tables', ${TABLES},
  'triggers', json((select json_group_array(json_array(tbl_name, sql)) from sqlite_schema where type = 'trigger')),
  'aggregates', ${introspects ? `json((select json_group_array(distinct name) from pragma_function_list where type in ('a', 'w')))` : 'null'},
  'functions', ${introspects ? `json((select json_group_array(distinct name) from pragma_function_list where not builtin and name <> 'like'))` : 'null'}
) as catalog`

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

/** The temporary table each connection's triggers log the rows its statements change into. A trigger names it bare:
 *  SQLite 3.46 refuses a schema's name on a table a trigger writes, and a `TEMP` trigger finds temporary tables first. */
const CHANGES_TABLE = '"__live_changes"'
const CHANGES = `temp.${CHANGES_TABLE}`

/** The names of the change log's triggers on a connection, from a previous catalog, as JSON. */
const CHANGE_LOG_TRIGGERS = `select json_group_array(name) from temp.sqlite_schema where type = 'trigger' and name like '\\_\\_live\\_%' escape '\\'`

/** The connection's count of changes, which keys the log's rows (the count once a row is logged): a rollback doesn't
 *  take it back. */
const CHANGE_COUNT = 'SELECT total_changes()'
/** The rows logged after a count, and the count now: a `SELECT`, which leaves `changes()` to the app's statements. */
const READ_CHANGES = `SELECT "id", "table", "kind", "old", "new", total_changes() FROM ${CHANGES} WHERE "id" > ? ORDER BY "id"`
/** A write changing more rows counts as changing its tables whole. Fewer than `MAX_CHANGES`: the log holds about as many
 *  at rest, and its size slows every write (10,000 rows cost a write 20 to 30 %). */
const LOGGED_ROWS = 1_000
/** The log keeps the rows logged within the connection's last this many changes: each trigger deletes the older ones,
 *  a change of its own that `changes()` doesn't count. A logged row takes up to three: its change, its log row and the
 *  log row it deletes. */
const LOGGED_CHANGES = 3 * LOGGED_ROWS

/** SQLite has no roles: a connection reads every table whole. */
const READABLE: Access = { readable: 'table', rowSecurity: false }

const VOLATILE_FUNCTIONS = ['random', 'randomblob', 'changes', 'total_changes', 'last_insert_rowid', 'date', 'time']
  .concat(['datetime', 'julianday', 'unixepoch', 'strftime', 'timediff', 'current_timestamp', 'current_date'])
  .concat(['current_time'])

/** SQLite's names for a column's affinity: its type name decides it, and `ANY` in a `STRICT` table has none (`blob`). */
function affinityOf(type: string, strict: boolean): 'integer' | 'text' | 'blob' | 'real' | 'numeric' {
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
    // A column without affinity holds values of any storage class, which compare by class first.
    category: isText ? 'S' : affinity === 'blob' ? 'X' : 'N',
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

/** `changeLog`: the connections log the rows their statements change. */
function catalogOf(answer: string, changeLog: boolean): Catalog {
  const row = JSON.parse(answer) as CatalogRow
  const tables = new Map<string, Table>()
  const catalog: Catalog = {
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
    aggregates: new Set((row.aggregates ?? BUILT_IN_AGGREGATES).flatMap((name) => [name, AGGREGATES[name] ?? name])),
    defaultSearchPath: ['main'],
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
  for (const t of row.tables) {
    const definition = t.type === 'table' ? definitionOf(t.sql) : undefined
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

/** The functions `node` calls, by their names without a schema. */
function calledFunctions(node: unknown): string[] {
  const called: string[] = []
  walk(node, (key, call) => {
    if (key !== 'FuncCall') return
    const name = names(call.funcname).at(-1)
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
  const columns = t.columns.map(([column, type, , hidden, notNull]) =>
    columnOf(foldAscii(column), type, collationOf(definition, foldAscii(column)), {
      // A table whose definition can't be read may be `STRICT`.
      strict: definition?.kind !== 'ordinary' || definition.strict,
      generated: hidden === 2 || hidden === 3,
      notNull: notNull === 1,
    }),
  )
  return {
    id: `main.${name}`,
    sqlName: `${quote('main')}.${quote(name)}`,
    columns,
    column: new Map(columns.map((c) => [c.name, c])),
    primaryKey: t.columns
      .filter(([, , primaryKey]) => primaryKey > 0)
      .sort(([, , a], [, , b]) => a - b)
      .map(([column]) => foldAscii(column)),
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
    virtual: definition?.kind === 'virtual',
  }
}

/** The collation of `column`; `undefined` when the definition can't be read. */
function collationOf(definition: Definition | undefined, column: string): string | undefined {
  if (!definition) return undefined
  if (definition.kind === 'virtual') return 'binary'
  return definition.collations.get(column) ?? 'binary'
}

/** What `table`'s trigger `sql` writes, and how. */
function addTrigger(table: Table, sql: string, catalog: Catalog): void {
  const { events, written, replaced } = triggerOf(sql, catalog)
  if (wordsAfter(wordsOf(sql), 'raise').includes('fail')) table.failKeepsChanges = true
  table.alsoReplaces = union([table.alsoReplaces ?? new Set(), replaced])
  for (const write of events) table.alsoWrites[write] = union([table.alsoWrites[write], written])
  if (events.includes('update') && written !== 'all' && written.has(table.id)) table.updateChangesOtherColumns = true
}

/** A table's `CREATE TABLE`: a virtual table's, whose module tells its columns, or an ordinary table's, with its
 *  columns' collations, and whether it's `STRICT` (an `ANY` column has no affinity). */
type Definition = {
  /** A constraint's conflict clause is `REPLACE`: an `INSERT` or `UPDATE` may delete the rows it conflicts with. */
  conflictReplace: boolean
  /** A constraint's conflict clause is `FAIL`: a write that fails keeps the rows it changed before. */
  conflictFail: boolean
} & ({ kind: 'virtual' } | { kind: 'ordinary'; collations: Map<string, string>; strict: boolean })

/** What a table's `CREATE TABLE` tells beyond the pragmas; `undefined` when it can't be read. */
function definitionOf(sql: string | null): Definition | undefined {
  if (!sql) return undefined
  const words = wordsOf(sql)
  const conflicts = wordsAfter(words, 'conflict')
  const conflictReplace = conflicts.includes('replace')
  const conflictFail = conflicts.includes('fail')
  if (words[1] === 'virtual') return { kind: 'virtual', conflictReplace, conflictFail }
  const table = parseSqlite(sql)?.statements[0]?.CreateTable
  if (!table) return undefined
  const collations = new Map<string, string>()
  for (const column of table.columns as Ast[]) {
    for (const { option } of column.options as Ast[]) {
      if (option.Collation) collations.set(identifier(column.name), objectName(option.Collation).join('.'))
    }
  }
  return { kind: 'ordinary', collations, conflictReplace, conflictFail, strict: table.strict === true }
}

/** The words of `sql`, in lower case. */
function wordsOf(sql: string): string[] {
  return tokensOf(sql).flatMap((t) => (t.word ? [t.word] : []))
}

/** The word right after each `word` (`ON CONFLICT FAIL`, `RAISE(FAIL, …)`). */
function wordsAfter(words: string[], word: string): string[] {
  const after: string[] = []
  for (const [i, w] of words.entries()) {
    const next = words[i + 1]
    if (w === word && next) after.push(next)
  }
  return after
}

/** `column` and `parentColumn` only for a key of one column. */
type Key = { parent: string; column?: string; parentColumn?: string; onDelete: string; onUpdate: string }

const ACTIONS: Record<string, string> = { CASCADE: 'c', 'SET NULL': 'n', 'SET DEFAULT': 'd' }

/** A table's foreign keys of one column (`pragma_foreign_key_list` lists a key of several columns once per column). */
function keysOf(rows: CatalogRow['tables'][number]['keys']): Key[] {
  const columnsPerKey = new Map<number, number>()
  for (const [id] of rows) columnsPerKey.set(id, (columnsPerKey.get(id) ?? 0) + 1)
  return rows.flatMap(([id, parent, column, parentColumn, onUpdate, onDelete], i): Key[] => {
    if (rows.findIndex(([other]) => other === id) !== i) return []
    const single = columnsPerKey.get(id) === 1
    return [
      {
        parent,
        ...(single ? { column: foldAscii(column) } : {}),
        ...(single && parentColumn ? { parentColumn: foldAscii(parentColumn) } : {}),
        onDelete: ACTIONS[onDelete] ?? 'a',
        onUpdate: ACTIONS[onUpdate] ?? 'a',
      },
    ]
  })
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

/** The writes that fire a trigger, the tables its statements write, and those they may write with `REPLACE` (`'all'`
 *  when that can't be told). */
function triggerOf(
  sql: string,
  catalog: Catalog,
): { events: ('insert' | 'update' | 'delete')[]; written: TableSet; replaced: TableSet } {
  const trigger = parseSqlite(sql)?.statements[0]?.CreateTrigger
  const statements = trigger?.statements?.BeginEnd?.statements as Ast[] | undefined
  if (!statements) return { events: ['insert', 'update', 'delete'], written: 'all', replaced: 'all' }
  const events = (trigger.events as Ast[]).map((e) => variant(e)[0].toLowerCase() as 'insert' | 'update' | 'delete')
  const written = new Set<string>()
  const replaced = new Set<string>()
  for (const body of statements) {
    if (body.Query) continue
    const target = writeTarget(body)
    const table = target && catalog.find(target, catalog.defaultSearchPath)
    if (!table) return { events, written: 'all', replaced: 'all' }
    written.add(table.id)
    if (variant(body)[1].or === 'Replace' || table.conflictReplace) replaced.add(table.id)
  }
  return {
    events,
    written: tablesChangedBy(
      [...written].map((id) => [id, undefined]),
      catalog,
    ),
    replaced,
  }
}

/** The statements creating the change log on a connection, and its triggers on every table but virtual ones; `ours`:
 *  the connection's triggers of a previous catalog (`CHANGE_LOG_TRIGGERS`), dropped first. A row's image names its
 *  columns: one the table no longer has, or doesn't have yet, is unknown. */
function changeLogSetup(catalog: Catalog, ours: string[]): string[] {
  const statements = [
    `CREATE TEMP TABLE IF NOT EXISTS ${CHANGES} ("id" INTEGER PRIMARY KEY, "table" TEXT, "kind" TEXT, "old" TEXT, "new" TEXT)`,
    ...ours.map((name) => `DROP TRIGGER IF EXISTS temp.${quote(name)}`),
  ]
  for (const table of catalog.tables.values()) {
    if (table.isView || table.virtual) continue
    const image = (row: string) =>
      `json_object(${table.columns.map((c) => `${sqlString(c.name)}, ${SQLITE.text(`${row}.${quote(c.name)}`, c)}`).join(', ')})`
    const images = {
      insert: ['NULL', image('NEW')],
      update: [image('OLD'), image('NEW')],
      delete: [image('OLD'), 'NULL'],
    }
    for (const [kind, [old, now]] of Object.entries(images)) {
      statements.push(
        `CREATE TEMP TRIGGER ${quote(`__live_${table.id}_${kind}`)} AFTER ${kind.toUpperCase()} ON ${table.sqlName} BEGIN ` +
          `INSERT INTO ${CHANGES_TABLE} ("id", "table", "kind", "old", "new") VALUES (total_changes() + 1, ${sqlString(table.id)}, '${kind}', ${old}, ${now}); ` +
          `DELETE FROM ${CHANGES_TABLE} WHERE "id" <= total_changes() - ${LOGGED_CHANGES}; END`,
      )
    }
  }
  return statements
}

/** The changes `READ_CHANGES` gave after the count `after`; `undefined` past `LOGGED_ROWS`, or when the log may no
 *  longer hold some of them. */
function changesOfLog(rows: Rows, after: number, catalog: Catalog): Change[] | undefined {
  const last = rows.at(-1)
  if (rows.length > LOGGED_ROWS || (last && Number(last[0]) - after > LOGGED_CHANGES)) return undefined
  return rows.map(([, table, kind, old, now]): Change => {
    // The triggers above log every change with its table, and the images its kind has.
    assert(typeof table === 'string')
    const image = (text: string | null | undefined) => {
      assert(typeof text === 'string')
      return rowOf(Object.entries(JSON.parse(text)))
    }
    if (!catalog.tables.has(table)) return { table, kind: 'unknown' }
    if (kind === 'insert') return { table, kind: 'insert', new: image(now) }
    if (kind === 'delete') return { table, kind: 'delete', old: image(old) }
    return { table, kind: 'update', old: image(old), new: image(now) }
  })
}
