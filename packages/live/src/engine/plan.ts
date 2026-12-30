export { plansOf, ofRows, READS_EVERYTHING }
export type { Plan, ReadPlan, WritePlan, PositionalWrite, TransactionPlan, UnknownWritePlan, ChangedTables }

import type { SnapshotPer, Table } from '../core/catalog.js'
import type { Cascade } from '../core/effects.js'
import type { TableSet } from '../core/vocabulary.js'
import type { ReadShape } from '../match/readShape.js'
import type { RoleChange, SetConfig, SettingsChange } from './sessionSettings.js'

/** `chain`: a `COMMIT` or `ROLLBACK` `AND CHAIN`, which starts the next transaction at once. */
type TransactionPlan =
  | { kind: 'transaction'; action: 'begin'; snapshotPer?: SnapshotPer }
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
  /** Outside a transaction, it may commit on its way (`CALL`, `DO`): what it did until then stays when it fails. */
  commits?: boolean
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
  /** Which hidden columns the rows carry, in order: row images, and whether an upsert inserted when Postgres can't return
   *  the old row. */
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
  /** A temporary table created (Postgres), which no other session sees: from then on its name means it in its session, or
   *  until its transaction ends (`untilCommit`). */
  | { kind: 'temporaryTable'; name: string; untilCommit: boolean }
  /** `PRAGMA temp_store = …` (SQLite): the connection's TEMP objects, its change log among them, are deleted. */
  | { kind: 'tempDropped' }
  | { kind: 'several'; plans: Plan[] }
  /** A write whose rows its connection's change log holds (SQLite): those of `tables`; `also`: the tables it may
   *  change besides. */
  | { kind: 'logged'; tables: ChangedTables; also: ChangedTables }

/** A read of every table, whose result can't be bounded. */
const READS_EVERYTHING: ReadShape = { aliases: [], alsoReads: 'all', hiddenColumns: [], operands: [] }

/** The statements of `plan`: those of a text of several, or itself. */
function plansOf(plan: Plan): Plan[] {
  if (plan.kind === 'several') return plan.plans
  return [plan]
}

/** What a statement that changes rows only may change: `'unnamed'` for every table. */
function ofRows(tables: TableSet): ChangedTables {
  if (tables === 'all') return 'unnamed'
  return tables
}
