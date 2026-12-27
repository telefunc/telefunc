export { changeLogSetup, changesOfLog, CHANGE_LOG_TRIGGERS, CHANGE_COUNT, READ_CHANGES }

// The rows each connection's statements change, logged by temporary triggers into a temporary table.

import type { Catalog } from '../../core/catalog.js'
import { quote, sqlString } from '../../core/tree.js'
import { rowOf, type Change, type Rows } from '../../core/vocabulary.js'
import { assert } from '../../util/assert.js'
import { SQLITE } from './dialect.js'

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
