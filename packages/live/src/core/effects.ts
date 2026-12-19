export { sideEffects, actionOf, tablesChangedBy, alsoWrites, cascadesOf, WRITES_OF_ANY_KIND }
export type { Cascade }

// What a write changes besides its own rows: what its table's triggers, rules and foreign key actions change, in turn.

import type { ForeignKey, Table, Write, Written, Catalog } from './catalog.js'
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
  for (const kind of write ? [write] : WRITES_OF_ANY_KIND) {
    const also = table.alsoWrites[kind]
    if (also === 'all') return 'all'
    for (const id of also) effects.push([id, undefined])
    for (const key of table.referencedBy) {
      const action = actionOf(key, kind)
      if (action) effects.push([key.table, action])
    }
  }
  return effects
}

/** What a foreign key's action does to the referencing rows when their parent gets `write` (`assigned`: the columns
 *  an update assigns, when known). */
function actionOf(key: ForeignKey, write: Write, assigned?: string[]): 'delete' | 'update' | undefined {
  if (write === 'delete')
    return key.onDelete === 'c' ? 'delete' : ['n', 'd'].includes(key.onDelete) ? 'update' : undefined
  const keyAssigned = !assigned || !key.parentColumn || assigned.includes(key.parentColumn)
  return write === 'update' && keyAssigned && ['c', 'n', 'd'].includes(key.onUpdate) ? 'update' : undefined
}

/** The tables of `written`, and every table writing them may change: their side effects, then those of writing those,
 *  and so on. */
function tablesChangedBy(written: Written[], catalog: Catalog): TableSet {
  const reached = new Set<string>()
  const seen = new Set<string>()
  const pending = [...written]
  while (pending.length > 0) {
    const [id, write] = pending.pop()!
    const key = `${write}\0${id}`
    if (seen.has(key)) continue
    seen.add(key)
    reached.add(id)
    const table = catalog.tables.get(id)
    if (!table) continue
    const effects = sideEffects(table, write)
    if (effects === 'all') return 'all'
    pending.push(...effects)
  }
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
  for (const write of writes) {
    const also = table.alsoWrites[write]
    if (also === 'all') return 'all'
    for (const id of also) written.push([id, undefined])
    for (const key of table.referencedBy) {
      const child = catalog.tables.get(key.table)!
      if (write === 'delete' && key.onDelete === 'c' && key.column) {
        // Its deleted rows are found by key; what deleting them changes counts as a whole.
        const effects = sideEffects(child, 'delete')
        if (effects === 'all') return 'all'
        written.push(...effects)
        continue
      }
      // A trigger or a generated column may change a key the `SET` list doesn't name.
      const keyMayChange = table.updateChangesOtherColumns || table.columns.some((c) => c.generated)
      const action = actionOf(key, write, keyMayChange ? undefined : assigned)
      if (action) written.push([child.id, action])
    }
  }
  return tablesChangedBy(written, catalog)
}

/** How many levels of cascades a delete reads: past them, a cycle of keys (a tree's) counts whole. */
const CASCADE_DEPTH = 4

/** The cascades of deleting rows of `table` (`Cascade`), and what the delete changes besides their rows; `undefined`
 *  when the catalog can't name it. `rows`: SQL for the rows a key references among the deleted ones, `IN (…)` or
 *  `= …`, from their `column`; `read`: SQL reading the images of a table's rows, named `alias`, `from` its rows. */
function cascadesOf(
  table: Table,
  catalog: Catalog,
  rows: (column: string) => string,
  read: (table: Table, alias: string, from: string) => Cascade['read'],
  depth = 1,
): { of: Cascade[]; alsoWrites: ReadonlySet<string> } | undefined {
  const named = (written: Written[] | 'all') => {
    const tables = written === 'all' ? 'all' : tablesChangedBy(written, catalog)
    return tables === 'all' ? undefined : tables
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
    const from = `FROM ${child.sqlName} AS ${alias} WHERE ${alias}.${quote(key.column)} ${rows(key.parentColumn)}`
    const next =
      write === 'delete'
        ? cascadesOf(child, catalog, (column) => `IN (SELECT ${alias}.${quote(column)} ${from})`, read, depth + 1)
        : { of: [], alsoWrites: named(sideEffects(child, 'update')) }
    // The rows a first-level `CASCADE` deletes are found by key, unread (`cascadedDeletes()`).
    const whole = named(depth === 1 && write === 'delete' ? sideEffects(child, 'delete') : [[child.id, write]])
    if (!next?.alsoWrites || !whole) return undefined
    const reach = [child.id, ...next.of.flatMap((c) => c.reach)]
    of.push({
      table: child,
      key,
      write,
      read: read(child, alias, from),
      next: next.of,
      reach,
      alsoWrites: next.alsoWrites,
      whole,
    })
  }
  const alsoWrites = named(written)
  return alsoWrites && { of, alsoWrites }
}
