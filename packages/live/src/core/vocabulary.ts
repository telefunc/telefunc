export { rowOf, HIDDEN_PREFIX }
export type { Change, Row, TableSet }

// The words every layer exchanges: rows, the changes a write makes to them, and sets of tables.

/** A row image: each column's value in Postgres's text form, `null` for SQL `NULL`. A column absent from the object
 *  has an unknown value. */
type Row = Readonly<Record<string, string | null>>

/** A committed change to a table, with the images of the rows it wrote. `old` may lack columns: an `UPDATE` on
 *  Postgres < 18 only tells which columns it assigned. */
type Change =
  | { table: string; kind: 'insert'; new: Row }
  | { table: string; kind: 'update'; old: Row; new: Row }
  /** `several`: every row matching `old` (the columns it has) may have been deleted, by a foreign key's cascade. */
  | { table: string; kind: 'delete'; old: Row; several?: true }
  /** Any row of `table` may have changed in any way; `*`: any table. */
  | { table: string; kind: 'unknown' }

/** Tables by id (`schema.name`), or every table. */
type TableSet = ReadonlySet<string> | 'all'

/** The prefix of the names of our own columns and aliases in the queries we send. */
const HIDDEN_PREFIX = '__live_'

/** A row image from its `[column, value]` pairs: a value other than text or `null` is unknown, left out. */
function rowOf(values: [string, unknown][]): Row {
  return Object.fromEntries(
    values.filter((entry): entry is [string, string | null] => entry[1] === null || typeof entry[1] === 'string'),
  )
}
