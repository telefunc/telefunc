export {
  planRead,
  plansOf,
  writesReached,
  ofRows,
  setConfigsChange,
  namesHiddenColumns,
  READS_EVERYTHING,
  ROLE_SETTINGS,
  UNKNOWN_ROLE,
}
export type {
  Plan,
  ReadPlan,
  WritePlan,
  PositionalWrite,
  TransactionPlan,
  UnknownWritePlan,
  ChangedTables,
  RoleChange,
  SearchPath,
  SettingsChange,
  SetConfig,
  Argument,
}

import { callsVolatile, union, type Catalog, type Table } from '../core/catalog.js'
import type { Cascade } from '../core/effects.js'
import { walk, type Node } from '../core/tree.js'
import { HIDDEN_PREFIX, type TableSet } from '../core/vocabulary.js'
import { instrument } from '../match/instrument.js'
import { analyzeRead, type ReadShape } from '../match/readShape.js'

/** `chain`: a `COMMIT` or `ROLLBACK` `AND CHAIN`, which starts the next transaction at once. */
type TransactionPlan =
  | { kind: 'transaction'; action: 'begin' }
  | { kind: 'transaction'; action: 'commit' | 'rollback'; chain: boolean }
  | { kind: 'transaction'; action: 'savepoint' | 'release' | 'rollbackTo'; savepoint: string }

/** A statement whose changes aren't captured row by row: every listed table may have changed. `settings`: how it may
 *  also change settings of its session (`DO`, `DISCARD`, a function of the app's setting them), or those new sessions
 *  start with; `role`: its role among them, or `setConfigs`: the `set_config()` calls it makes, which may set them.
 *  `unread`: the parser couldn't read it, so it may be a read too. */
type UnknownWritePlan = {
  kind: 'unknownWrite'
  tables: ChangedTables
  schemaChange: boolean
  settings?: SettingsChange
  role?: RoleChange
  setConfigs?: SetConfig[]
  unread?: true
  /** As `WritePlan.undoneByFailure`. */
  undoneByFailure?: true
}

type ReadPlan = {
  kind: 'read'
  shape: ReadShape
  /** The statement with the hidden columns appended to its select list; `undefined` when it has none. */
  liveText: string | undefined
  /** The index of the caller's value each parameter of `liveText` takes, when they aren't the caller's values. */
  liveValues?: number[]
  /** Identical reads may share one run: it calls no volatile function (`Catalog.volatileFunctions`). */
  shareable: boolean
  /** How its role and settings change: a function of the app's it calls may set them. */
  role?: RoleChange
  settings?: SettingsChange
}

/** A write as `WritePlan.positional` gives it. */
type PositionalWrite = { text: string; params: number[]; keys: string[]; names?: { text: string; params: number[] } }

type WritePlan = {
  kind: 'write'
  table: Table
  statement: 'insert' | 'update' | 'delete'
  /** The statement with images of the written rows appended to its `RETURNING` list. */
  text: string
  /** The app's parameter each of `text`'s takes, when they aren't the app's in order (`Dialect.bindParams()`). */
  params?: number[]
  hadReturning: boolean
  /** The write as a driver whose rows come as objects sends it with `readsFirst` (D1's `batch()`) when it has a
   *  `RETURNING` of its own: each of its columns aliased `keys[i]` by its position, then the hidden ones; `names`: a read
   *  of no rows giving those columns' names as SQLite gives them. Built when first asked; `undefined` when the list
   *  can't be cut into its items. */
  positional?: () => PositionalWrite | undefined
  /** Which hidden columns the rows carry, in order: row images, and whether an upsert inserted (Postgres < 18, which
   *  has no `old` image). */
  images: ('new' | 'old' | 'inserted')[]
  /** The columns an `UPDATE` (or an upsert's update) assigns. */
  assigned: string[]
  /** A query of ours reading the rows the write will change as they are before it, an `old` image each, sent right
   *  before it in the same transaction; `params`: the write's parameter each of its own takes (`Dialect.bindParams()`).
   *  SQLite's `RETURNING` has no old row. */
  readsFirst?: { text: string; params: number[] }
  /** An upsert's conflict target, whose values tell which row `readsFirst` read each new row was (an update's keep
   *  their primary key). */
  conflictTarget?: string[]
  /** What the write changes besides the rows it returns and those a cascade deletes by key (`cascadedDeletes()`): what
   *  the table's triggers write and the rows its foreign key actions change, then what those changes change in turn. */
  alsoWrites: ReadonlySet<string>
  /** SQLite: `alsoWrites` changes only with each row the write changes, as its triggers and foreign key actions act
   *  for each row (Postgres also has statement triggers). */
  alsoWritesPerRow?: true
  /** SQLite: a failure undoes all the write changed, since no `OR FAIL` can apply to it. */
  undoneByFailure?: true
  /** A delete's cascades, read while a live read reads their tables; `alsoWrites`: what the delete changes besides
   *  its rows and theirs. Postgres reads them in the delete's own `RETURNING`, a column each spliced in at `at`: its
   *  subqueries read the rows as they were before the statement. SQLite's ran after the cascade: a query of ours reads
   *  them first (`readsFirst`). */
  cascades?: { of: Cascade[]; alsoWrites: ReadonlySet<string>; at?: number }
}

/** What a statement may have changed: rows of these tables, or anything (`'all'`, schema changes included).
 *  `'unnamed'`: rows only, of tables the catalog can't name (what a rule or a function of the app's writes); the locks
 *  its transaction holds name them (`namingQueries()`). */
type ChangedTables = TableSet | 'unnamed'

type Plan =
  | ReadPlan
  | WritePlan
  | TransactionPlan
  | UnknownWritePlan
  /** `SET`, `SET LOCAL`, `RESET`: the settings of its session change (a role, a `search_path`, what a row level
   *  security policy reads). `role`: how its role changes. */
  | { kind: 'session'; settings: SettingsChange; role?: RoleChange }
  | { kind: 'none' }
  /** `PRAGMA temp_store = …` (SQLite): the connection's TEMP objects, its change log among them, are deleted. */
  | { kind: 'tempDropped' }
  | { kind: 'several'; plans: Plan[] }
  /** A write whose rows its connection's change log holds (SQLite): those of `tables`; `also`: the tables it may
   *  change besides. */
  | { kind: 'logged'; tables: ChangedTables; also: ChangedTables }

/**
 * How a statement changes its session's role (`Plan.role`):
 * - `set`: to the role `SET [LOCAL] ROLE` names.
 * - `unknown`: to a role it doesn't name: a function of the app's, `DO`, `CALL`, `set_config()` of the role,
 *   `RESET ROLE`, `SET ROLE NONE`, `SESSION AUTHORIZATION`, `RESET ALL`, `DISCARD`.
 */
type RoleChange = { kind: 'set'; role: string; local: boolean } | { kind: 'unknown' }

/** A `search_path` as a session's statements set it: as sessions start (`default`), the schemas it names, or one the
 *  text doesn't tell (`unknown`). */
type SearchPath = 'default' | 'unknown' | readonly string[]

/** How a statement changes its session's settings: until its transaction ends (`local`), for good (`session`), back to
 *  how sessions start (`reset`: `RESET ALL`, `DISCARD ALL`), or how sessions start from now on (`start`: `ALTER ROLE …
 *  SET`), which makes the database's sessions differ for good. `searchPath`: the `search_path` it sets, if it does. */
type SettingsChange = { scope: 'local' | 'session' | 'reset' | 'start'; searchPath?: SearchPath }

/** An argument of a call: written out, a parameter (its index in the values), or an expression the text doesn't tell
 *  the value of. */
type Argument =
  | { kind: 'constant'; value: string | boolean | null }
  | { kind: 'param'; index: number }
  | { kind: 'expression' }

/** A `set_config(name, value, local)` call. */
type SetConfig = { name: Argument; local: Argument }

const UNKNOWN_ROLE: RoleChange = { kind: 'unknown' }
/** The settings naming a session's role. */
const ROLE_SETTINGS = new Set(['role', 'session_authorization'])

/** A read of every table, whose result can't be bounded. */
const READS_EVERYTHING: ReadShape = { aliases: [], alsoReads: 'all', hiddenColumns: [], operands: [] }

function planRead(
  select: Node,
  text: string | undefined,
  catalog: Catalog,
  searchPath: readonly string[] | undefined,
): ReadPlan {
  const shape = instrument(analyzeRead(select, { catalog, searchPath, text }))
  const shareable = !callsVolatile(select, catalog) && !reachesVolatile(shape, catalog) && !samplesAnew(select)
  const tables = shape.aliases.map((alias) => alias.table)
  if (shape.hiddenColumns.length === 0 || !text || namesHiddenColumns(text, tables))
    return { kind: 'read', shape, liveText: undefined, shareable }
  const { dialect } = catalog
  const splices = shape.hiddenAt ?? [
    // `SELECT FROM t` has no list to append to.
    { from: select.targetList && dialect.topLevelFrom(text), columns: shape.hiddenColumns.map((c) => c.expression) },
  ]
  const placed: { from: number; columns: string[] }[] = []
  for (const { from, columns } of splices) {
    if (from === undefined) return { kind: 'read', shape, liveText: undefined, shareable }
    placed.push({ from, columns })
  }
  let liveText = text
  // From the last: a splice leaves the byte offsets before it as they were.
  for (const { from, columns } of placed.toSorted((a, b) => b.from - a.from)) {
    const hidden = columns.map((expression, i) => `${expression} AS "${HIDDEN_PREFIX}${i}"`)
    liveText = dialect.insertAt(liveText, from, `, ${hidden.join(', ')} `)
  }
  return { kind: 'read', shape, liveText, shareable }
}

/** Whether a statement's own columns may have the names of the hidden columns it would be sent with: its text names
 *  one (`v AS "__live_0"`), or a table it reads has one (`*`). A row holds one value per name: ours would take theirs. */
function namesHiddenColumns(text: string, tables: readonly Table[]): boolean {
  if (text.toLowerCase().includes(HIDDEN_PREFIX)) return true
  return tables.some((table) => table.columns.some((column) => column.name.startsWith(HIDDEN_PREFIX)))
}

/** The tables a read reaches: its own and those its views and policies read, or every table when what it reads isn't
 *  known. */
function tablesReached(shape: ReadShape, catalog: Catalog): Table[] {
  if (shape.alsoReads === 'all') return [...catalog.tables.values()]
  const reached = [...shape.aliases.map((alias) => alias.table.id), ...shape.alsoReads]
  return reached.flatMap((id) => catalog.tables.get(id) ?? [])
}

/** Whether a read samples a table without `REPEATABLE`: two runs may keep different rows. */
function samplesAnew(select: Node): boolean {
  let anew = false
  walk(select, (key, value) => {
    if (key === 'RangeTableSample' && !value.repeatable) anew = true
  })
  return anew
}

/** Whether a read may call a volatile function through what it reads: a view or a policy calling one (`Table.volatile`). */
function reachesVolatile(shape: ReadShape, catalog: Catalog): boolean {
  return tablesReached(shape, catalog).some((table) => table.volatile)
}

/** What a read writes through what it reads: a view or a policy calling a volatile function that writes
 *  (`Table.writes`). */
function writesReached(shape: ReadShape, catalog: Catalog): TableSet | undefined {
  const writes = tablesReached(shape, catalog).flatMap((table) => table.writes ?? [])
  return writes.length > 0 ? union(writes) : undefined
}

/** The statements of `plan`: those of a text of several, or itself. */
function plansOf(plan: Plan): Plan[] {
  return plan.kind === 'several' ? plan.plans : [plan]
}

/** What a statement that changes rows only may change: `'unnamed'` for every table. */
function ofRows(tables: TableSet): ChangedTables {
  return tables === 'all' ? 'unnamed' : tables
}

/** How a statement's `set_config()` calls, given `values`, change its session: its role to one they don't name when
 *  one may set it, and its settings, the `search_path` among them when one may set it. */
function setConfigsChange(
  setConfigs: SetConfig[],
  values: readonly unknown[],
): { role?: RoleChange; settings: SettingsChange } {
  const names = setConfigs.map((call) => valueOf(call.name, values))
  const setsRole = names.some((name) => typeof name !== 'string' || ROLE_SETTINGS.has(name.toLowerCase()))
  const setsPath = names.some((name) => typeof name !== 'string' || name.toLowerCase() === 'search_path')
  // `set_config(…, true)` lasts until the transaction ends; any other, for good.
  const local = setConfigs.every((call) => valueOf(call.local, values) === true)
  const settings: SettingsChange = { scope: local ? 'local' : 'session', ...(setsPath && { searchPath: 'unknown' }) }
  return { ...(setsRole && { role: UNKNOWN_ROLE }), settings }
}

/** What `argument` is bound to; `undefined` when the text doesn't tell. */
function valueOf(argument: Argument, values: readonly unknown[]): unknown {
  switch (argument.kind) {
    case 'constant':
      return argument.value
    case 'param':
      return values[argument.index]
    case 'expression':
      return undefined
  }
}
