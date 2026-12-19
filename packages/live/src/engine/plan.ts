export { planRead, writesReached, ofRows, roleChangeOf, READS_EVERYTHING, ROLE_SETTINGS }
export type { Plan, ReadPlan, WritePlan, TransactionAction, ChangedTables, RoleChange, SettingName }

import { callsVolatile, union, type Catalog, type Table } from '../core/catalog.js'
import type { Cascade } from '../core/effects.js'
import type { Node } from '../core/tree.js'
import { HIDDEN_PREFIX, type TableSet } from '../core/vocabulary.js'
import { instrument } from '../match/instrument.js'
import { analyzeRead, type ReadShape } from '../match/readShape.js'

type TransactionAction = 'begin' | 'commit' | 'rollback' | 'savepoint' | 'release' | 'rollbackTo'

type ReadPlan = {
  kind: 'read'
  shape: ReadShape
  /** The statement with the hidden columns appended to its select list; `undefined` when it has none. */
  liveText: string | undefined
  /** The index of the caller's value each parameter of `liveText` takes, when they aren't the caller's values. */
  liveValues?: number[]
  /** Identical reads may share one run: it calls no volatile function (`Catalog.volatileFunctions`). */
  shareable: boolean
  /** How its role changes: a function of the app's it calls may set it. */
  role?: RoleChange
}

type WritePlan = {
  kind: 'write'
  table: Table
  statement: 'insert' | 'update' | 'delete'
  /** The statement with images of the written rows appended to its `RETURNING` list. */
  text: string
  /** The app's parameter each of `text`'s takes, when they aren't the app's in order (`Dialect.bindParams()`). */
  params?: number[]
  hadReturning: boolean
  /** The write as a driver whose rows come as objects sends it with `readsFirst` (D1's `batch()`): each column of its
   *  own `RETURNING` aliased `keys[i]` by its position, then the hidden ones; `names`: a read of no rows giving those
   *  columns' names as SQLite gives them. */
  positional?: { text: string; params: number[]; keys: string[]; names?: { text: string; params: number[] } }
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
 *  its transaction holds name them (`isUnnamed()`). */
type ChangedTables = TableSet | 'unnamed'

type Plan =
  | ReadPlan
  | WritePlan
  /** `chain`: a `COMMIT` or `ROLLBACK` `AND CHAIN`, which starts the next transaction at once. */
  | { kind: 'transaction'; action: TransactionAction; savepoint?: string; chain?: boolean }
  /** A statement whose changes aren't captured row by row: every listed table may have changed. `changesSession`: it
   *  may also change settings of its session (`set_config()`, `DISCARD`), or those new sessions start with; `role`:
   *  its role among them, or `setConfigs`: the settings its `set_config()` calls set, which may name it. `unread`: the
   *  parser couldn't read it, so it may be a read too. */
  | {
      kind: 'unknownWrite'
      tables: ChangedTables
      schemaChange: boolean
      changesSession?: boolean
      role?: RoleChange
      setConfigs?: SettingName[]
      unread?: true
      /** As `WritePlan.undoneByFailure`. */
      undoneByFailure?: true
    }
  /** `SET`, `RESET`: the settings of its session change (a role, a `search_path`, what a row level security policy
   *  reads). `role`: how its role changes. */
  | { kind: 'session'; role?: RoleChange }
  /** `SET LOCAL` is one too, until its transaction ends. `changesPath`: it sets the `search_path`. */
  | { kind: 'none'; role?: RoleChange; changesPath?: boolean }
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

/** The setting a `set_config()` call sets: written out, a parameter (its index in the values), or an expression
 *  (`undefined`). */
type SettingName = { constant: string | null } | { param: number } | undefined

const UNKNOWN_ROLE: RoleChange = { kind: 'unknown' }
/** The settings naming a session's role. */
const ROLE_SETTINGS = new Set(['role', 'session_authorization'])

/** A read of every table, whose result can't be bounded. */
const READS_EVERYTHING: ReadShape = { aliases: [], alsoReads: 'all', hiddenColumns: [], operands: [] }

function planRead(select: Node, text: string | undefined, catalog: Catalog): ReadPlan {
  const shape = instrument(analyzeRead(select, catalog, text))
  const shareable = !callsVolatile(select, catalog) && !reachesVolatile(shape, catalog)
  if (shape.hiddenColumns.length === 0 || !text) return { kind: 'read', shape, liveText: undefined, shareable }
  const { dialect } = catalog
  const splices = shape.hiddenAt ?? [
    { from: dialect.topLevelFrom(text), columns: shape.hiddenColumns.map((c) => c.expression) },
  ]
  if (splices.some((s) => s.from === undefined)) return { kind: 'read', shape, liveText: undefined, shareable }
  let liveText = text
  // From the last: a splice leaves the byte offsets before it as they were.
  for (const { from, columns } of splices.toSorted((a, b) => b.from! - a.from!)) {
    const hidden = columns.map((expression, i) => `${expression} AS "${HIDDEN_PREFIX}${i}"`)
    liveText = dialect.splice(liveText, from!, `, ${hidden.join(', ')} `)
  }
  return { kind: 'read', shape, liveText, shareable }
}

/** The tables a read reaches: its own and those its views and policies read, or every table when what it reads isn't
 *  known. */
function tablesReached(shape: ReadShape, catalog: Catalog): Table[] {
  if (shape.alsoReads === 'all') return [...catalog.tables.values()]
  const reached = [...shape.aliases.map((alias) => alias.table.id), ...shape.alsoReads]
  return reached.flatMap((id) => catalog.tables.get(id) ?? [])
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

/** What a statement that changes rows only may change: `'unnamed'` for every table. */
function ofRows(tables: TableSet): ChangedTables {
  return tables === 'all' ? 'unnamed' : tables
}

/** How a statement's `set_config()` calls, setting `settings` with `values`, change its session's role: to one they
 *  don't name when one may set it; `undefined` when none does. */
function roleChangeOf(settings: SettingName[], values: readonly unknown[]): RoleChange | undefined {
  return settings.some((setting) => setsRole(setting, values)) ? UNKNOWN_ROLE : undefined
}

function setsRole(setting: SettingName, values: readonly unknown[]): boolean {
  const name = !setting ? undefined : 'constant' in setting ? setting.constant : values[setting.param]
  return typeof name !== 'string' || ROLE_SETTINGS.has(name.toLowerCase())
}
