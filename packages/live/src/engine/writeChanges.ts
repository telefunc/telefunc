export { changesOfWrite, withColumns, cascadesFirst }
export type { ReadCascades }

// What a write changed: the queries of ours that read it, and the changes their rows tell.

import { getOrCreate } from 'telefunc/__internal'
import type { Catalog, Column, ForeignKey, Table } from '../core/catalog.js'
import { columnsOfKey, type Cascade } from '../core/effects.js'
import { unionAll } from '../core/tree.js'
import { compareAlike } from '../core/types.js'
import { HIDDEN_PREFIX, rowOf, type Change, type Row, type Rows, PRECISION_BUDGET } from '../core/vocabulary.js'
import { assert } from '../util/assert.js'
import type { WritePlan } from './plan.js'
import { anyRowOf, unknownChanges } from './planEffects.js'
import type { FollowUp } from './statement.js'

/** The images of the rows of the cascades `of` a delete, once read. `since`: when the delete was sent, if another
 *  connection may have written rows it deletes after they were read. */
type ReadCascades = { of: Cascade[]; rows: unknown[][][]; since: number | undefined }

/** What a write changed, from the `rows` its `RETURNING` gave; `before`: what `WritePlan.readsFirst` read, when the
 *  driver sent it. */
function changesOfWrite(
  plan: WritePlan,
  catalog: Catalog,
  rows: Rows | undefined,
  { before, cascaded }: { before: Rows | undefined; cascaded: ReadCascades | undefined },
): Change[] {
  const isTooMany = (read: Rows | undefined) => read !== undefined && read.length > PRECISION_BUDGET
  if (!rows || isTooMany(rows) || isTooMany(before)) return anyRowOf(plan.table, catalog)
  // An upsert's `RETURNING` doesn't tell an inserted row from an updated one: the rows it conflicted with do.
  if (plan.readsFirst && plan.statement === 'insert' && !before) return anyRowOf(plan.table, catalog)
  const changes = ownChanges(plan, rows, before)
  // A write that changed no row fired no row trigger and no foreign key action.
  if (plan.alsoWritesPerRow && rows.length === 0) return changes
  const unread = [...cascadedDeletes(plan, changes, catalog), ...unknownChanges(plan.alsoWrites)]
  if (!cascaded || cascaded.rows.flat().length > PRECISION_BUDGET) return [...changes, ...unread]
  // Only a plan with cascades reads them.
  assert(plan.cascades)
  const { of, since } = cascaded
  const told = [...changes, ...cascadeChanges(plan.cascades, cascaded), ...cascadedDeletes(plan, changes, catalog, of)]
  if (since === undefined) return told
  // Only a live read that had its rows after the delete was sent can hold one `cascaded` misses.
  return [...told, ...unread.map((change) => ({ ...change, since }))]
}

/** The changes to the rows of the write's own table. */
function ownChanges(plan: WritePlan, rows: Rows, before: Rows | undefined): Change[] {
  if (before) return pairedChanges(plan, rows, before)
  return returnedChanges(plan, rows)
}

/** The changes of a write whose `RETURNING` gives all it knows of its rows. */
function returnedChanges(plan: WritePlan, rows: Rows): Change[] {
  const changes: Change[] = []
  for (const row of rows) {
    const image = (which: WritePlan['images'][number]) => row[plan.images.indexOf(which)]
    const now = rowOfText(image('new'), plan.table)
    const old = rowOfText(image('old'), plan.table)
    // An upsert's `old` is `NULL` where it inserted, not a row of `NULL`s.
    const inserted =
      plan.statement === 'insert' &&
      (plan.assigned.length === 0 || image('inserted') === 'true' || image('old') === null)
    // A delete returns its rows' old images, an insert or an update their new ones.
    if (plan.statement === 'delete') {
      assert(old)
      changes.push({ table: plan.table.id, kind: 'delete', old })
      continue
    }
    assert(now)
    if (inserted) changes.push({ table: plan.table.id, kind: 'insert', new: now })
    else changes.push(updated(plan.table, plan.assigned, { old: old ?? assumedOld(now, plan), new: now }))
  }
  return changes
}

/** The changes of a write whose rows `before` it are known (`WritePlan.readsFirst`): each new row is an update of the
 *  old row with its key (an upsert's conflict target, else the primary key), or an insert. An old row no new row has
 *  the key of had its key changed, or an upsert's `WHERE` skipped it: it counts as deleted. */
function pairedChanges(plan: WritePlan, rows: Rows, before: Rows): Change[] {
  const { table } = plan
  const key = plan.conflictTarget ?? table.primaryKey
  const keyOf = (row: Row) => JSON.stringify(key.map((c) => row[c]))
  const olds = new Map<string, Row[]>()
  for (const [image] of before) {
    const old = rowOfText(image, table)
    assert(old)
    getOrCreate(olds, keyOf(old), () => []).push(old)
  }
  const changes: Change[] = rows.map((row): Change => {
    const now = rowOfText(row[plan.images.indexOf('new')], table)
    assert(now)
    const old = key.length > 0 && olds.get(keyOf(now))?.pop()
    if (!old) return { table: table.id, kind: 'insert', new: now }
    return { table: table.id, kind: 'update', old, new: now }
  })
  for (const remaining of olds.values())
    for (const old of remaining) changes.push({ table: table.id, kind: 'delete', old })
  return changes
}

/** An update assigning `assigned`, which left `rows` as they are. */
function updated(table: Table, assigned: string[], rows: { old: Row; new: Row }): Change {
  const update: Change = { table: table.id, kind: 'update', ...rows }
  const isUnknown = (column: Column) => rows.new[column.name] === undefined
  if (!table.columns.some(isUnknown)) return update
  const kept = columnsKept(table, assigned)?.filter(isUnknown) ?? []
  return { ...update, kept: kept.map((column) => column.name) }
}

/** The row before an `UPDATE`, as far as Postgres < 18 tells: the columns it kept as they were. */
function assumedOld(now: Row, { table, assigned }: WritePlan): Row {
  return rowOf((columnsKept(table, assigned) ?? []).map((c) => [c.name, now[c.name]]))
}

/** The columns an update assigning `assigned` keeps as they are: the others but for generated ones; `undefined` when a
 *  trigger may change any. */
function columnsKept(table: Table, assigned: string[]): Column[] | undefined {
  const moved = assigned.some((column) => table.partitionKey.has(column))
  if (table.updateChangesOtherColumns || (moved && table.insertChangesOtherColumns)) return undefined
  return table.columns.filter((c) => !c.generated && !assigned.includes(c.name))
}

/** The row of an image as `RETURNING` gives it, the text of a JSON array of its values. */
function rowOfText(text: string | null | undefined, table: Table): Row | undefined {
  if (typeof text !== 'string') return undefined
  return rowOfImage(JSON.parse(text) as unknown[], table)
}

function rowOfImage(values: unknown[], table: Table): Row {
  return rowOf(table.columns.map((c, i) => [c.name, values[i] ?? null]))
}

/** The rows a foreign key's `ON DELETE CASCADE` deletes, found by the key of each deleted parent (what deleting them
 *  changes in turn is in `WritePlan.alsoWrites`), but those of the cascades `read`. */
function cascadedDeletes(plan: WritePlan, changes: Change[], catalog: Catalog, read: Cascade[] = []): Change[] {
  if (plan.statement !== 'delete') return []
  const deletes: Change[] = []
  for (const key of plan.table.referencedBy) {
    if (key.onDelete !== 'c' || !key.column || read.some((cascade) => cascade.key === key)) continue
    const child = catalog.tables.get(key.table)
    assert(child)
    const [column, parentColumn] = columnsOfKey(key, child, plan.table)
    // The key finds rows its column's own comparison tells apart (a `NOCASE` parent's).
    if (!compareAlike(column, parentColumn)) {
      deletes.push({ table: child.id, kind: 'unknown' })
      continue
    }
    for (const change of changes) {
      if (change.kind !== 'delete') continue
      const old = { [column.name]: change.old[parentColumn.name] ?? null }
      deletes.push({ table: child.id, kind: 'delete', old, several: true })
    }
  }
  return deletes
}

/** The changes of the cascades `read`, from the images of their rows: each deleted, or its key set to `NULL` or to its
 *  default (unknown); and what the delete changes besides, as a whole: what their rows' triggers write, and the
 *  cascades not read. */
function cascadeChanges(cascades: NonNullable<WritePlan['cascades']>, read: ReadCascades): Change[] {
  const changes: Change[] = []
  /** The rows left without a parent, each once: several of its keys may lose theirs. */
  const orphans = new Map<string, { table: Table; old: Row; keys: ForeignKey[] }>()
  const also = new Set(cascades.alsoWrites)
  const add = (tables: ReadonlySet<string>) => tables.forEach((table) => also.add(table))
  const walk = (of: Cascade[]) => {
    for (const cascade of of) {
      const at = read.of.indexOf(cascade)
      if (at === -1) {
        add(cascade.whole)
        continue
      }
      add(cascade.alsoWrites)
      walk(cascade.next)
      const { table, key, write } = cascade
      const images = read.rows[at]
      assert(images)
      for (const image of images) {
        const old = rowOfImage(image, table)
        if (write === 'delete') changes.push({ table: table.id, kind: 'delete', old })
        else getOrCreate(orphans, JSON.stringify([table.id, image]), () => ({ table, old, keys: [] })).keys.push(key)
      }
    }
  }
  walk(cascades.of)
  for (const { table, old, keys } of orphans.values())
    changes.push(updated(table, columnNames(keys), { old, new: orphaned(table, old, keys) }))
  return [...changes, ...unknownChanges(also)]
}

/** `old`, once the parents `keys` reference were deleted, as far as the keys tell: each is `NULL`, or its default, which
 *  the catalog doesn't tell. */
function orphaned(table: Table, old: Row, keys: ForeignKey[]): Row {
  const kept = columnsKept(table, columnNames(keys))
  if (!kept) return {}
  const nulls = columnNames(keys.filter((key) => key.onDelete === 'n')).map((name): [string, null] => [name, null])
  return rowOf([...kept.map((c): [string, unknown] => [c.name, old[c.name]]), ...nulls])
}

/** The columns of `keys`, each a key of one. */
function columnNames(keys: ForeignKey[]): string[] {
  return keys.flatMap((key) => key.column ?? [])
}

/** `plan`'s text with a column of each of `cascades` after its images (Postgres: `WritePlan.cascades`). */
function withColumns(plan: WritePlan, cascades: Cascade[]): string {
  if (cascades.length === 0) return plan.text
  const at = plan.cascades?.at
  assert(at !== undefined)
  const columns = cascades.map((c, i) => `, ${c.read.text} AS "${HIDDEN_PREFIX}${plan.images.length + i}"`)
  return plan.text.slice(0, at) + columns.join('') + plan.text.slice(at)
}

/** A query of ours reading the rows of `cascades` (SQLite: `WritePlan.cascades`), each with its cascade's index:
 *  `done` gets the images of each one's. */
function cascadesFirst(
  cascades: Cascade[],
  values: readonly unknown[],
  done: (images: unknown[][][] | undefined) => void,
): FollowUp {
  // Each cascade names the statement's parameters by number: D1 takes at most 100 in a query.
  const last = Math.max(-1, ...cascades.flatMap((c) => c.read.params))
  return {
    text: unionAll(cascades.map((c, i) => `SELECT ${i} AS "${HIDDEN_PREFIX}c", ${c.read.text}`)),
    values: values.slice(0, last + 1),
    done: (rows) =>
      done(rows && cascades.map((_, i) => rows.filter((r) => Number(r[0]) === i).map((r) => JSON.parse(String(r[1]))))),
  }
}
