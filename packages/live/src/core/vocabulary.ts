export { rowOf, coarsen, enqueue, HIDDEN_PREFIX, PRECISION_BUDGET, SCHEMA_CHANGE, ANY_TABLE, UNNAMED, WIDE }
export type { Change, Row, Rows, TableSet }

// The words every layer exchanges: rows, the changes a write makes to them, and sets of tables.

/** A row image: each column's value in Postgres's text form, `null` for SQL `NULL`. A column absent from the object
 *  has an unknown value. */
type Row = Readonly<Record<string, string | null>>

/** The rows of a query of ours, or a statement's hidden columns: each value in the database's text form. */
type Rows = (string | null)[][]

/** A committed change to a table, with the images of the rows it wrote. `old` may lack columns: an `UPDATE` on
 *  Postgres < 18 only tells which columns it assigned. `since`: the reads that had their rows before then
 *  (`performance.now()`) hold none it is about. */
type Change = { since?: number } & (
  | { table: string; kind: 'insert'; new: Row }
  /** `kept`: the columns it left as they were whose values are unknown. */
  | { table: string; kind: 'update'; old: Row; new: Row; kept?: string[] }
  /** `several`: every row matching `old` (the columns it has) may have been deleted, by a foreign key's cascade. */
  | { table: string; kind: 'delete'; old: Row; several?: true }
  /** Any row of `table` may have changed in any way; `*`: any table. */
  | { table: string; kind: 'unknown' }
  /** The schema changed (`table` is `*`): any row of any table may have changed, and what each host knows of the
   *  schema is wrong. */
  | { table: string; kind: 'schema' }
)

/** Tables by id (`schema.name`), or every table. */
type TableSet = ReadonlySet<string> | 'all'

/** The prefix of the names of our own columns and aliases in the queries we send. */
const HIDDEN_PREFIX = '__live_'

/** Past this many rows or changes, detail is dropped rather than kept: a read's result keys, a write's rows, a
 *  transaction's or a feed's waiting changes, a tally's counts. Any change to a matching row then counts, which keeps
 *  the memory a write takes bounded, and the time each open list takes to be told of it (a 100,000-row `UPDATE` took
 *  twice as long). */
const PRECISION_BUDGET = 10_000

/** The most bytes a value may take (on Postgres, compressed in its table; on SQLite, characters of text) for an image to
 *  hold it: a wider one is unknown. */
const WIDE = 16_384

/** A change to any row of any table. */
const ANY_TABLE: Change = { table: '*', kind: 'unknown' }

/** A change to rows of tables the catalog can't name (what a rule or a function of the app's wrote). Before the
 *  transaction commits, the tables it locked name them, so it's told from `ANY_TABLE`, which it otherwise counts as. */
const UNNAMED: Change = { table: '*', kind: 'unknown' }

const SCHEMA_CHANGE: Change = { table: '*', kind: 'schema' }

/** `changes`, as changes to any row of their tables; `UNNAMED` stays itself, for the locks to name, and so does a
 *  schema change, for the other hosts to load the schema again. */
function coarsen(changes: Change[]): Change[] {
  const tables = new Set<string>()
  const kept = new Set<Change>()
  for (const change of changes) {
    if (change === UNNAMED || change.kind === 'schema') kept.add(change)
    else tables.add(change.table)
  }
  return [...[...tables].map((table): Change => ({ table, kind: 'unknown' })), ...kept]
}

/** Adds `changes` to those `waiting`; past `PRECISION_BUDGET`, any row of their tables may have changed. */
function enqueue(waiting: Change[], changes: Change[]): void {
  for (const change of changes) waiting.push(change)
  if (waiting.length > PRECISION_BUDGET) waiting.splice(0, waiting.length, ...coarsen(waiting))
}

/** A row image from its `[column, value]` pairs: a value other than text or `null` is unknown, left out. */
function rowOf(values: [string, unknown][]): Row {
  return Object.fromEntries(
    values.filter((entry): entry is [string, string | null] => entry[1] === null || typeof entry[1] === 'string'),
  )
}
