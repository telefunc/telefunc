export { accessAnswered, accessOf, callsVolatile, isRowsRead, readsOfCalls, withTemporary, writesOfCalls, union }
export type {
  Access,
  AccessRow,
  Catalog,
  RoleAccess,
  Column,
  Table,
  ForeignKey,
  RowSecurity,
  SnapshotPer,
  Write,
  Written,
}

import type { Dialect } from './dialect.js'
import type { Constants } from './functions.js'
import { isAggregateCall, namesOf, walk, type Node, type RangeVar } from './tree.js'
import type { ValueType } from './types.js'
import type { TableSet } from './vocabulary.js'

/** The kinds of write that fire a table's triggers and rules. */
type Write = 'insert' | 'update' | 'delete' | 'truncate'

/** A table written, by a kind of write (`undefined`: any). */
type Written = readonly [table: string, write: Write | undefined]

/** What a role sees of a table: what it may `SELECT`, the whole table or each of its columns (system columns such as
 *  `xmax` aren't among them), and whether row level security filters the rows it reads, and so those a `RETURNING`
 *  gives it. */
type Access = { readable: 'table' | 'columns' | undefined; rowSecurity: boolean }

/** What a role sees of each table (`Access`), by table id, and the schemas it may use, which its `search_path` names
 *  tables from. */
type RoleAccess = { tables: ReadonlyMap<string, Access>; schemas: ReadonlySet<string> }

type Column = ValueType & {
  name: string
  /** Its collation, as SQL names it: every text column has one. */
  collationName?: string
  /** No row has a `NULL` there. */
  notNull: boolean
  /** Computed from the row's other columns (`GENERATED ALWAYS AS`): an `UPDATE` changes it without assigning it. */
  generated: boolean
}

type Table = {
  id: string
  /** Quoted, schema-qualified. */
  sqlName: string
  columns: Column[]
  column: Map<string, Column>
  primaryKey: string[]
  isView: boolean
  /** A view's `SELECT`, each table it names qualified as the view means it: a read of the view reads its rows through
   *  it. `undefined` for a security barrier view, or one naming a table the catalog doesn't know. */
  definition?: Node
  /** A read of this table also reads these: a view's tables, the tables its row-level security policies read. */
  alsoReads: TableSet
  /** A read of it may call a volatile function (`Catalog.volatileFunctions`): its view or its row-level security
   *  policies call one, or can't be read. */
  volatile?: boolean
  /** A read of it writes these: what the functions its view or its row-level security policies call write
   *  (`writesOfCalls()`), every table when those can't be read. */
  writes?: TableSet
  /** Postgres: the columns its row-level security policies decide by: a row matching a read's conditions may still be
   *  hidden from it. `undefined` without row-level security. */
  policyColumns?: ReadonlySet<string>
  /** Postgres: its row-level security: which of its rows a read sees. `undefined` without. */
  rowSecurity?: RowSecurity
  /** What each kind of write to this table also changes: the tables its triggers write. Every table (`'all'`) when the
   *  catalog can't name them: a rule, a column default or a trigger calling a function of the app's, SQL a trigger
   *  builds at run time, a view's tables. */
  alsoWrites: Record<Write, TableSet>
  /** Foreign keys of other tables referencing this one, with their actions: those changing the referencing rows
   *  (`ON DELETE CASCADE`, ...), and those that don't (`NO ACTION`, `RESTRICT`), which `TRUNCATE … CASCADE` follows. */
  referencedBy: ForeignKey[]
  /** Postgres: the tables it inherits from, theirs too (a partition's partitioned tables): its rows are theirs. */
  ancestors: string[]
  /** Postgres: the tables inheriting from it, theirs too: a write to it may change their rows, and fire their triggers
   *  and their foreign keys' actions (`alsoWrites` and `referencedBy` hold theirs). */
  descendants: string[]
  /** Postgres: the columns choosing a row's partition, those of its partitions' own partitions too: an `UPDATE` changing
   *  one may move the row to another partition. */
  partitionKey: Set<string>
  /** An `UPDATE` can change any column, its `SET` list names it or not: a `BEFORE` row trigger may. Generated columns
   *  (`Column.generated`) change with those they're computed from. */
  updateChangesOtherColumns: boolean
  /** Postgres: a `BEFORE INSERT` row trigger may change any column, which it does to a row an `UPDATE` moves to another
   *  partition too. */
  insertChangesOtherColumns: boolean
  /** SQLite: a constraint's conflict clause is `REPLACE`, so a write may delete the rows it conflicts with. */
  conflictReplace?: boolean
  /** SQLite: the tables its triggers may change without the change log telling: a virtual one, or one written with
   *  `REPLACE`, which deletes rows without firing their triggers (while `recursive_triggers` is off). */
  alsoUnlogged?: TableSet
  /** SQLite: a constraint's conflict clause is `FAIL`, or a trigger on the table calls `RAISE(FAIL)`, so a write that
   *  fails may keep the rows it changed before. */
  failKeepsChanges?: boolean
  /** SQLite: a virtual table, or one it keeps its data in, whose writes no trigger sees. */
  virtual?: boolean
}

/** The policies deciding which rows of a table a `SELECT` sees: those one of the `permissive` ones lets it see, and each
 *  of the others. `active`: SQL telling whether they apply to the role asking. */
type RowSecurity = { active: string; policies: RowPolicy[] }

/** `applies`: SQL telling whether it applies to the role asking; `using`: its condition on a row. */
type RowPolicy = { permissive: boolean; applies: string; using: Node }

/** `table.column` references the parent's `parentColumn`; on a parent's delete or key update the child rows are
 *  deleted (`CASCADE`) or set to `NULL` or their default. */
type ForeignKey = { table: string; column?: string; parentColumn?: string; onDelete: string; onUpdate: string }

type Catalog = {
  /** How the matcher reads and writes the database's SQL. */
  dialect: Dialect
  /** The name the database's changes go to the other servers under; `undefined` for a database no other process can
   *  open (in memory, or a temporary file): two of those are two databases. */
  database: string | undefined
  /** The role that loaded the catalog, which connections start as, what it sees of each table, by id, and the schemas
   *  it may use. */
  role: string
  access: Map<string, Access>
  schemas: ReadonlySet<string>
  serverVersion: number
  constants: Constants
  tables: Map<string, Table>
  /** User-defined functions: a statement calling one may read any table (but those `functionReads` names), and write
   *  any table when it's one of `writingFunctions`. */
  functions: Set<string>
  /** The tables a call of a function of `functions` reads, with those the functions it calls read, when their bodies tell
   *  (Postgres: every function of that name is in SQL or PL/pgSQL, naming every table it reads). */
  functionReads?: Map<string, TableSet>
  /** The functions in SQL or a procedural language: a write calling one, or firing a trigger, rule or default that
   *  calls one, may write any table, whatever the function's volatility (a `STABLE` function's body may call a
   *  volatile one). A function in C (`internal` included: `uuid_generate_v4()`) is taken to compute a value; a
   *  procedure isn't. */
  writingFunctions: Set<string>
  /** The functions of `writingFunctions` a call of which may change its session's settings (`SET`, `set_config()`):
   *  their body, or that of a function they call, does, or can't be read. */
  functionsSettingSession: Set<string>
  /** Postgres: the functions whose value the settings of the session, its role and their arguments decide (Supabase's
   *  `auth.uid()`), with the type each returns: every function of that name reads no table and calls no other function
   *  than `current_setting()` and these. */
  sessionFunctions?: ReadonlyMap<string, readonly [schema: string, type: string]>
  /** Postgres: the procedures that may commit on their way, or call one that does. */
  committingProcedures?: Set<string>
  /** The tables a call of a function of `writingFunctions` changes, when its body tells: those it writes, and those
   *  writing them changes (`tablesChangedBy()`). Postgres: every function of that name is in SQL or PL/pgSQL, building
   *  no SQL at run time. */
  functionWrites?: Map<string, TableSet>
  /** The functions `node` calls, with those the defaults of the arguments they leave out call: the caller evaluates
   *  those. */
  calls(node: unknown): string[]
  /** The aggregate functions of every schema, built-in ones and the app's, by name: a call of one makes a read an
   *  aggregate. */
  aggregates: Set<string>
  /** The volatile functions of every schema, built-in ones included (`random()`, `nextval()`, `clock_timestamp()`):
   *  two calls may return different values. */
  volatileFunctions: Set<string>
  /** The functions of every schema an overload of which returns a set (`generate_series()`, `unnest()`): called in a
   *  select list, a row becomes as many rows as the set has, none for an empty one. */
  setReturningFunctions: Set<string>
  /** The `search_path` of the session that loaded the catalog, which every session starts with. */
  defaultSearchPath: readonly string[]
  /** What a transaction takes its snapshots for, unless a statement sets it. */
  snapshotPer: SnapshotPer
  /** The types the domains a type name may mean are over, through domains over domains: of the domain of that name in
   *  every schema when it's unqualified; none when no domain has it. */
  domainBases(typeNames: string[]): (readonly [schema: string, name: string])[]
  /** The table a name means; `undefined` when unknown, or when it may mean several (`named()`). */
  find(table: RangeVar, searchPath: readonly string[] | undefined): Table | undefined
  /** Every table a name may mean: in any schema, unless qualified or resolved by `searchPath` (the `search_path` of
   *  the session naming it, `undefined` when unknown). */
  named(table: RangeVar, searchPath: readonly string[] | undefined): Table[]
  /** Whether a name that means no table of the app's is one of the database's own describing its schema (`pg_class`,
   *  `sqlite_schema`): only a schema change alters what it holds. */
  describesSchema(table: RangeVar): boolean
  /** Postgres: the temporary tables of the session a statement is planned for (`withTemporary()`), but for those with the
   *  name of a table of `tables`. */
  temporary?: ReadonlySet<string>
  /** SQLite: each connection logs the rows its statements change (`LOGGED_SQLITE_ENGINE`). */
  changeLog?: boolean
  /** SQLite: `PRAGMA schema_version` as the catalog loaded. */
  schemaVersion?: string
}

/** Whether each statement of a transaction sees what committed before it (`read committed`), or all of them what had
 *  committed before the first (`repeatable read`, `serializable`, SQLite). */
type SnapshotPer = 'statement' | 'transaction'

type AccessRow = [table: string, readable: 'table' | 'columns' | null, rowSecurity: boolean]

function union(sets: TableSet[]): TableSet {
  if (sets.includes('all')) return 'all'
  return new Set(sets.flatMap((s) => [...s]))
}

/** `catalog` for a statement of a session with temporary tables named `temporary`: each hides the table of its name, which
 *  the statement names no more. */
function withTemporary(catalog: Catalog, temporary: readonly string[]): Catalog {
  const hiding = temporary.filter((relname) => catalog.named({ relname }, undefined).length > 0)
  return {
    ...catalog,
    temporary: new Set(temporary.filter((relname) => !hiding.includes(relname))),
    named: (table, searchPath) => {
      if (!table.schemaname && temporary.includes(table.relname)) return []
      return catalog.named(table, searchPath)
    },
  }
}

/** Whether `node` calls one of `Catalog.volatileFunctions`. */
function callsVolatile(node: unknown, catalog: Catalog): boolean {
  return catalog.calls(node).some((name) => catalog.volatileFunctions.has(name))
}

/** Whether a plain `SELECT` returns rows of its tables, one per row it reads: it neither groups nor aggregates them,
 *  nor calls a window function, nor one returning a set, which makes a row none or several (in `ORDER BY` too). */
function isRowsRead(select: Node, catalog: Catalog): boolean {
  if (select.groupClause || select.havingClause || select.windowClause) return false
  let rows = true
  walk([select.targetList, select.sortClause], (key, value) => {
    if (key === 'FuncCall') {
      const name = namesOf(value.funcname).at(-1) ?? ''
      if (value.over || isAggregateCall(value, catalog.aggregates) || catalog.setReturningFunctions.has(name))
        rows = false
    }
    return key !== 'SubLink'
  })
  return rows
}

/** What the app's functions `node` calls read (`Catalog.functionReads`): every table for one whose body doesn't tell. */
function readsOfCalls(node: unknown, catalog: Catalog): TableSet {
  const called = catalog.calls(node).filter((name) => catalog.functions.has(name))
  return union(called.map((name) => catalog.functionReads?.get(name) ?? 'all'))
}

/** What the functions of the app's `node` calls write (`Catalog.functionWrites`): every table for one whose body doesn't
 *  tell. A `STABLE` function's own statements can't write, but the functions it calls can: a read calling one writes
 *  what they write. */
function writesOfCalls(node: unknown, catalog: Catalog): TableSet {
  const called = catalog.calls(node).filter((name) => catalog.writingFunctions.has(name))
  return union(called.map((name) => catalog.functionWrites?.get(name) ?? 'all'))
}

/** The role `ACCESS_QUERY` or `ROLE_QUERY` ran as, and what it sees, from its answer. */
function accessAnswered(answer: string): { role: string; access: RoleAccess | undefined } {
  const { role, access, schemas } = JSON.parse(answer) as {
    role: string
    access: AccessRow[] | null
    schemas: string[]
  }
  if (!access) return { role, access: undefined }
  return { role, access: { tables: accessOf(access), schemas: new Set(schemas) } }
}

/** `ACCESS_ROWS`' rows by table id. */
function accessOf(rows: AccessRow[]): Map<string, Access> {
  return new Map(
    rows.map(([table, readable, rowSecurity]) => [table, { readable: readable ?? undefined, rowSecurity }]),
  )
}
