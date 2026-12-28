export { SqliteChangeLog, LOADED_SCHEMA_VERSION }

// The rows each connection's statements change, logged by temporary triggers into a temporary table.

import type { Catalog, Column, Table } from '../../core/catalog.js'
import { quote, sqlString } from '../../core/tree.js'
import { HIDDEN_PREFIX, rowOf, WIDE, type Change, type Row, type Rows } from '../../core/vocabulary.js'
import type { ChangeLog, SyncConnection } from '../../engine/engine.js'
import { assert } from '../../util/assert.js'
import { SQLITE } from './dialect.js'

/** A write changing more rows counts as changing its tables whole. Fewer than `PRECISION_BUDGET`: the log holds about as many
 *  at rest, and its size slows every write (10,000 rows cost a write 20 to 30 %). */
const LOGGED_ROWS = 1_000

/** The log keeps the rows logged within the connection's last this many changes: each trigger deletes the older ones,
 *  a change of its own that `changes()` doesn't count. A logged row takes up to three: its change, its log row and the
 *  log row it deletes. */
const LOGGED_CHANGES = 3 * LOGGED_ROWS

/** The rows read stay in the log until there are this many: deleting them after each write would slow it by a third. */
const READ_ROWS = 20

/** Of a wider table, only its first columns are logged, the others' values being unknown: SQLite gives a query's rows
 *  at most 2,000 columns, and reading the log takes three for each, besides two of its own. */
const LOGGED_COLUMNS = 666

/** What the log holds of a value past `WIDE`, by whether an `UPDATE` changed it: its class isn't its column's, so it's
 *  read as unknown (`Dialect.text()`). */
const TOO_WIDE = `'${HIDDEN_PREFIX}wide'`
const TOO_WIDE_CHANGED = `'${HIDDEN_PREFIX}wide_changed'`

/** The connection's count of changes, which keys the log's rows (the count once a row is logged): a rollback doesn't
 *  take it back. */
const CHANGE_COUNT = 'SELECT total_changes()'

/** A count SQLite keeps of the schema's changes, whoever makes them. */
const SCHEMA_VERSION = 'PRAGMA schema_version'

/** The same as a `SELECT`: SQLite then loads what other connections changed of the schema, which it doesn't for a
 *  `PRAGMA`, nor for a trigger made on a table they changed. */
const LOADED_SCHEMA_VERSION = 'SELECT schema_version FROM pragma_schema_version'

/** The names of the triggers of the connection's logs, as JSON. */
const TRIGGERS = `SELECT json_group_array(name) FROM temp.sqlite_schema
  WHERE type = 'trigger' AND name LIKE '\\_\\_live\\_%' ESCAPE '\\'`

/** The log's columns holding the values a row had, and those it has, by the position of the table's columns. */
const OLD = 'old'
const NEW = 'new'

/** Reads the changes of one table logged after a count, each with its key in the log. */
type Reader = (after: number) => { id: number; change: Change }[]

/** The log of a connection, for the tables `catalog` holds. It keeps the values as they are: turning them into text in
 *  the triggers would slow every write, since SQLite compiles them into each statement writing their table. The queries
 *  reading it turn them into text, prepared once. */
class SqliteChangeLog implements ChangeLog {
  private readonly connection: SyncConnection
  private readonly catalog: Catalog
  private readonly table: string
  /** The rows logged after a count, and the count now: a `SELECT`, which leaves `changes()` to the app's statements. */
  private readonly logged: (values: unknown[]) => Rows
  private readonly readers = new Map<string, Reader>()
  private readonly count: () => number
  /** The count the log was read up to. */
  private upTo: number
  /** How many of its rows were read. */
  private readRows = 0
  private readonly schemaVersion: () => string

  constructor(connection: SyncConnection, catalog: Catalog) {
    this.connection = connection
    this.catalog = catalog
    const readCount = connection.prepare(CHANGE_COUNT)
    this.count = () => Number(readCount([])[0]?.[0])
    this.upTo = this.count()
    const tables = [...catalog.tables.values()].filter((table) => !table.isView && !table.virtual)
    const width = tables.reduce((widest, table) => Math.max(widest, loggedColumns(table).length), 0)
    // One of its own for each width: SQLite can't drop a log that an open iterator writes. A trigger names it bare:
    // SQLite 3.46 refuses a schema's name on a table a trigger writes, and a `TEMP` trigger finds temporary tables first.
    this.table = `"__live_changes_${width}"`
    const images = [...imageColumns(OLD, width), ...imageColumns(NEW, width)]
    // SQLite damages a temporary database it wrote to a file, when it undoes a write there: every later write fails as
    // "malformed". Ours stays in memory.
    connection.exec('PRAGMA temp.cache_spill = 2147483647')
    const columns = ['"id" INTEGER PRIMARY KEY', '"table"', '"kind"', ...images].join(', ')
    connection.exec(`CREATE TEMP TABLE IF NOT EXISTS ${this.table} (${columns})`)
    this.close()
    const readVersion = connection.prepare(SCHEMA_VERSION)
    this.schemaVersion = () => String(readVersion([])[0]?.[0])
    for (const table of tables) for (const trigger of this.triggersOf(table)) connection.exec(trigger)
    this.logged = connection.prepare(
      `SELECT "id", "table", total_changes() FROM temp.${this.table} WHERE "id" > ? ORDER BY "id"`,
    )
  }

  read(): Change[] | undefined {
    const after = this.upTo
    const logged = this.logged([after])
    const last = logged.at(-1)
    if (!last) return []
    this.upTo = Number(last[2])
    this.readRows += logged.length
    if (logged.length > LOGGED_ROWS || Number(last[0]) - after > LOGGED_CHANGES) return undefined
    const tables = new Set(logged.map(([, table]) => table))
    const rows = [...tables].flatMap((table) => this.readerOf(table)(after))
    // In the order they changed, whatever their tables.
    return rows.sort((a, b) => a.id - b.id).map(({ change }) => change)
  }

  clear(): void {
    if (this.readRows < READ_ROWS) return
    this.connection.exec(`DELETE FROM temp.${this.table} WHERE "id" <= ${this.upTo}`)
    this.upTo = this.count()
    this.readRows = 0
  }

  isOutdated(): boolean {
    return this.schemaVersion() !== this.catalog.schemaVersion
  }

  /** SQLite doesn't load a trigger whose table another connection dropped, and drops none it didn't load: one made under
   *  the same name is loaded, and dropping it deletes both. */
  close(): void {
    const triggers: string[] = JSON.parse(this.connection.value(TRIGGERS))
    for (const trigger of triggers.map(quote)) {
      this.connection.exec(
        `CREATE TEMP TRIGGER IF NOT EXISTS ${trigger} AFTER INSERT ON temp.${this.table} BEGIN SELECT 1; END`,
      )
      this.connection.exec(`DROP TRIGGER temp.${trigger}`)
    }
  }

  private triggersOf(table: Table): string[] {
    const { length } = loggedColumns(table)
    const [olds, news] = [imageColumns(OLD, length), imageColumns(NEW, length)]
    const trigger = (kind: Change['kind'], columns: string[], row: string[]) => {
      const name = quote(`__live_${table.id}_${kind}`)
      return (
        `CREATE TEMP TRIGGER ${name} AFTER ${kind.toUpperCase()} ON ${table.sqlName} BEGIN ` +
        `INSERT INTO ${this.table} ("id", "table", "kind", ${columns.join(', ')}) ` +
        `VALUES (total_changes() + 1, ${sqlString(table.id)}, '${kind}', ${row.join(', ')}); ` +
        `DELETE FROM ${this.table} WHERE "id" <= total_changes() - ${LOGGED_CHANGES}; END`
      )
    }
    return [
      trigger('insert', news, valuesOf('NEW', table)),
      trigger('update', [...olds, ...news], [...valuesOf('OLD', table), ...valuesOf('NEW', table, 'OLD')]),
      trigger('delete', olds, valuesOf('OLD', table)),
    ]
  }

  private readerOf(id: string | null | undefined): Reader {
    // The triggers above log every change with its table.
    assert(typeof id === 'string')
    let reader = this.readers.get(id)
    if (!reader) {
      const table = this.catalog.tables.get(id)
      assert(table)
      reader = this.prepareReader(table)
      this.readers.set(id, reader)
    }
    return reader
  }

  private prepareReader(table: Table): Reader {
    const columns = loggedColumns(table)
    const [olds, news] = [imageColumns(OLD, columns.length), imageColumns(NEW, columns.length)]
    const texts = [olds, news].flatMap((image) => image.map((value, i) => SQLITE.text(value, columns[i])))
    const same = columns.map((_, i) => `iif(${olds[i]} IS ${news[i]}, '1', '0')`)
    const rows = this.connection.prepare(
      `SELECT "id", "kind", ${[...texts, ...same].join(', ')} FROM temp.${this.table} ` +
        `WHERE "id" > ? AND "table" = ${sqlString(table.id)}`,
    )
    return (after) =>
      rows([after]).map(([id, kind, ...values]) => {
        const old = rowOf(columns.map(({ name }, i) => [name, values[i]]))
        const now = rowOf(columns.map(({ name }, i) => [name, values[columns.length + i]]))
        const isSame = (i: number) => values[2 * columns.length + i] === '1'
        const kept = columns.filter(({ name }, i) => !(name in now) && isSame(i)).map(({ name }) => name)
        return { id: Number(id), change: changeOf(table.id, kind, { old, now, kept }) }
      })
  }
}

function changeOf(
  table: string,
  kind: string | null | undefined,
  { old, now, kept }: { old: Row; now: Row; kept: string[] },
): Change {
  if (kind === 'insert') return { table, kind, new: now }
  if (kind === 'delete') return { table, kind, old }
  return { table, kind: 'update', old, new: now, kept }
}

function loggedColumns(table: Table): Column[] {
  return table.columns.slice(0, LOGGED_COLUMNS)
}

/** The values a trigger on `table` logs of its `row`; `old`: that of the row an `UPDATE` changed into `row`. */
function valuesOf(row: 'OLD' | 'NEW', table: Table, old?: 'OLD'): string[] {
  return loggedColumns(table).map((column) => {
    const name = quote(column.name)
    const value = `${row}.${name}`
    if (!mayBeWide(column)) return value
    let mark = markOf(TOO_WIDE, column)
    if (old) mark = `iif(${value} IS ${old}.${name} COLLATE BINARY, ${mark}, ${markOf(TOO_WIDE_CHANGED, column)})`
    return `CASE WHEN length(${value}) > ${WIDE} THEN ${mark} ELSE ${value} END`
  })
}

/** Whether `column` holds text or bytes: one declared `JSON` or `DATETIME` has a number affinity. */
function mayBeWide({ sqlType }: Column): boolean {
  return sqlType !== 'integer' && sqlType !== 'real'
}

/** `mark` as a value of another class than those `column` holds. */
function markOf(mark: string, column: Column): string {
  if (column.sqlType === 'blob') return mark
  return `CAST(${mark} AS BLOB)`
}

/** The log's first `count` columns of `side`. */
function imageColumns(side: string, count: number): string[] {
  return Array.from({ length: count }, (_, i) => `"${side}${i}"`)
}
