export { tablesChangedBy, alsoWrites, cascadesOf, columnsOfKey, WRITES_OF_ANY_KIND }
export type { Cascade }

// What a write changes besides its own rows: what its table's triggers, rules and foreign key actions change, in turn.

import { union, type Column, type ForeignKey, type Table, type Write, type Written, type Catalog } from './catalog.js'
import { assert } from '../util/assert.js'
import { sameEquality } from './collation.js'
import { quote } from './tree.js'
import { HIDDEN_PREFIX, type TableSet } from './vocabulary.js'

/** The rows of a table that a delete's foreign key actions change: those whose `key.column` is the `parentColumn` of
 *  a row deleted, by the statement or the cascade before. They're deleted (`CASCADE`), or their key set to `NULL` or
 *  its default (`SET NULL`, `SET DEFAULT`): an `update`. */
type Cascade = {
  table: Table
  key: ForeignKey
  write: 'delete' | 'update'
  /** SQL reading its rows' images: `rows()` given the alias and the images' text. */
  read: { text: string; params: number[] }
  /** The cascades of the rows it deletes. */
  next: Cascade[]
  /** Its table and those of the cascades past it: a live read of one of them has its rows read. */
  reach: string[]
  /** What changing its rows changes besides those of `next`, read; `whole`: what counts as changed when they aren't. */
  alsoWrites: ReadonlySet<string>
  whole: ReadonlySet<string>
}

const WRITES_OF_ANY_KIND: Write[] = ['insert', 'update', 'delete', 'truncate']

/** What writing `table` changes at once besides its own rows: the tables its triggers and rules write, and the
 *  referencing tables whose foreign key actions change rows. `'all'` when the catalog can't name them. */
function sideEffects(table: Table, write: Write | undefined): Written[] | 'all' {
  const effects: Written[] = []
  let kinds = WRITES_OF_ANY_KIND
  if (write) kinds = [write]
  for (const kind of kinds) {
    const also = firedBy(table, kind)
    if (also === 'all') return 'all'
    for (const id of also) effects.push([id, undefined])
    for (const key of table.referencedBy) {
      const action = actionOf(key, kind)
      if (action) effects.push([key.table, action])
    }
  }
  return effects
}

/** What the triggers and rules `write` fires write (`assigned`: the columns an update assigns, when known): an update
 *  moving a row to another partition fires those of a delete and an insert too. */
function firedBy(table: Table, write: Write, assigned?: string[]): TableSet {
  const { alsoWrites, partitionKey } = table
  const mayMove = write === 'update' && [...partitionKey].some((column) => !assigned || assigned.includes(column))
  if (!mayMove) return alsoWrites[write]
  return union([alsoWrites.update, alsoWrites.delete, alsoWrites.insert])
}

/** What a foreign key's action does to the referencing rows when their parent gets `write` (`assigned`: the columns
 *  an update assigns, when known). */
function actionOf(key: ForeignKey, write: Write, assigned?: string[]): 'delete' | 'update' | undefined {
  if (write === 'delete') {
    if (key.onDelete === 'c') return 'delete'
    if (['n', 'd'].includes(key.onDelete)) return 'update'
    return undefined
  }
  if (write !== 'update' || !['c', 'n', 'd'].includes(key.onUpdate)) return undefined
  if (assigned && key.parentColumn && !assigned.includes(key.parentColumn)) return undefined
  return 'update'
}

/** The tables of `written`, and every table writing them may change: their side effects, then those of writing those,
 *  and so on. */
function tablesChangedBy(written: Written[], catalog: Catalog): TableSet {
  const reached = new Set<string>()
  const seen = new Set<string>()
  /** Whether the catalog names every table writing `id` changes; the last effect is visited first. */
  const visit = ([id, write]: Written): boolean => {
    const key = `${write}\0${id}`
    if (seen.has(key)) return true
    seen.add(key)
    reached.add(id)
    const table = catalog.tables.get(id)
    if (!table) return true
    const effects = sideEffects(table, write)
    if (effects === 'all') return false
    return effects.toReversed().every(visit)
  }
  if (!written.toReversed().every(visit)) return 'all'
  return reached
}

/** What `writes` to `table` change besides their rows: `WritePlan.alsoWrites`. */
function alsoWrites(
  table: Table,
  writes: ('insert' | 'update' | 'delete')[],
  assigned: string[],
  catalog: Catalog,
): TableSet {
  const written: Written[] = []
  // A trigger or a generated column may change a key the `SET` list doesn't name.
  const keyMayChange = table.updateChangesOtherColumns || table.columns.some((c) => c.generated)
  let changed: string[] | undefined
  if (!keyMayChange) changed = assigned
  for (const write of writes) {
    const also = firedBy(table, write, changed)
    if (also === 'all') return 'all'
    for (const id of also) written.push([id, undefined])
    const byKeys = keyActions(table, write, changed, catalog)
    if (byKeys === 'all') return 'all'
    written.push(...byKeys)
  }
  return tablesChangedBy(written, catalog)
}

/** What `write` to `table` changes through the foreign keys referencing it (`assigned`: the columns an update assigns,
 *  when known); `'all'` when the catalog can't name it. */
function keyActions(table: Table, write: Write, assigned: string[] | undefined, catalog: Catalog): Written[] | 'all' {
  const written: Written[] = []
  for (const key of table.referencedBy) {
    const child = catalog.tables.get(key.table)
    assert(child)
    if (write === 'delete' && key.onDelete === 'c' && key.column) {
      // Its deleted rows are found by key; what deleting them changes counts as a whole.
      const effects = sideEffects(child, 'delete')
      if (effects === 'all') return 'all'
      written.push(...effects)
      continue
    }
    const action = actionOf(key, write, assigned)
    if (action) written.push([child.id, action])
  }
  return written
}

/** How many levels of cascades a delete reads: past them, a cycle of keys (a tree's) counts whole. */
const CASCADE_DEPTH = 4

/** The `COLLATE` a foreign key's column needs to compare with the one it references as the key does: under the parent's
 *  collation, or under its own, which keeps its index of use, when both call the same strings equal. Postgres refuses to
 *  compare two columns of different collations without one. */
function collationOfKey(key: ForeignKey, child: Table, parent: Table): string {
  const [column, parentColumn] = columnsOfKey(key, child, parent)
  if (column.collationName === parentColumn.collationName) return ''
  const isOwn = parentColumn.collation.deterministic && sameEquality(column.collation, parentColumn.collation)
  if (isOwn) return collateAs(column)
  return collateAs(parentColumn)
}

function collateAs({ collationName }: Column): string {
  if (collationName === undefined) return ''
  return ` COLLATE ${collationName}`
}

/** The column of a key of one column, and the one it references. */
function columnsOfKey(key: ForeignKey, child: Table, parent: Table): [Column, Column] {
  const column = key.column !== undefined && child.column.get(key.column)
  const parentColumn = key.parentColumn !== undefined && parent.column.get(key.parentColumn)
  assert(column && parentColumn)
  return [column, parentColumn]
}

/** How a dialect writes the SQL of cascades: `rows`, the rows a key references among the deleted ones, `IN (…)` or
 *  `= …`, from their `column`; `read`, reading the images of a table's rows, named `alias`, `from` its rows. */
type CascadeSql = {
  rows: (column: string) => string
  read: (table: Table, alias: string, from: string) => Cascade['read']
}

/** The cascades of deleting rows of `table` (`Cascade`), and what the delete changes besides their rows; `undefined`
 *  when the catalog can't name it. */
function cascadesOf(
  table: Table,
  catalog: Catalog,
  sql: CascadeSql,
  depth = 1,
): { of: Cascade[]; alsoWrites: ReadonlySet<string> } | undefined {
  const named = (written: Written[] | 'all') => {
    if (written === 'all') return undefined
    const tables = tablesChangedBy(written, catalog)
    if (tables === 'all') return undefined
    return tables
  }
  /** The cascades of what a key does to the rows of `child`, those of `rows`. */
  const cascadesPast = (child: Table, write: Cascade['write'], rows: CascadeSql['rows']) => {
    if (write === 'delete') return cascadesOf(child, catalog, { ...sql, rows }, depth + 1)
    return { of: [], alsoWrites: named(sideEffects(child, 'update')) }
  }
  const triggers = table.alsoWrites.delete
  if (triggers === 'all') return undefined
  const of: Cascade[] = []
  const written: Written[] = [...triggers].map((id) => [id, undefined])
  for (const key of table.referencedBy) {
    const write = actionOf(key, 'delete')
    const child = catalog.tables.get(key.table)
    if (!write) continue
    if (!child || !key.column || !key.parentColumn || depth > CASCADE_DEPTH) {
      written.push([key.table, write])
      continue
    }
    const alias = `"${HIDDEN_PREFIX}c${depth}"`
    const column = `${alias}.${quote(key.column)}${collationOfKey(key, child, table)}`
    const from = `FROM ${child.sqlName} AS ${alias} WHERE ${column} ${sql.rows(key.parentColumn)}`
    const rows = (column: string) => `IN (SELECT ${alias}.${quote(column)} ${from})`
    const next = cascadesPast(child, write, rows)
    let toldWhole: Written[] | 'all' = [[child.id, write]]
    // The rows a first-level `CASCADE` deletes are found by key, unread (`cascadedDeletes()`).
    if (depth === 1 && write === 'delete') toldWhole = sideEffects(child, 'delete')
    const whole = named(toldWhole)
    if (!next?.alsoWrites || !whole) return undefined
    const reach = [child.id, ...next.of.flatMap((c) => c.reach)]
    of.push({
      table: child,
      key,
      write,
      read: sql.read(child, alias, from),
      next: next.of,
      reach,
      alsoWrites: next.alsoWrites,
      whole,
    })
  }
  const alsoWrites = named(written)
  return alsoWrites && { of, alsoWrites }
}
