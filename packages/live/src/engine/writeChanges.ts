export { returnedChanges, pairedChanges, cascadedDeletes, cascadeChanges, withColumns, cascadesFirst }

// What a write changed: the queries of ours that read it, and the changes their rows tell.

import { getOrCreate } from 'telefunc/__internal'
import type { Table } from '../core/catalog.js'
import type { Cascade } from '../core/effects.js'
import { HIDDEN_PREFIX, rowOf, type Change, type Row, type Rows } from '../core/vocabulary.js'
import { assert } from '../util/assert.js'
import { unknownChanges } from './decide.js'
import type { FollowUp } from './liveDatabase.js'
import type { WritePlan } from './plan.js'

/** The changes of a write whose `RETURNING` gives all it knows of its rows. */
function returnedChanges(plan: WritePlan, rows: Rows): Change[] {
  const changes: Change[] = []
  for (const row of rows) {
    const image = (which: WritePlan['images'][number]) => row[plan.images.indexOf(which)]
    const now = imageOf(image('new'), plan.table)
    const old = imageOf(image('old'), plan.table)
    // An upsert's `old` is all `NULL` when it inserted.
    const inserted =
      plan.statement === 'insert' &&
      (plan.assigned.length === 0 || image('inserted') === 'true' || (old !== undefined && isAllNull(old)))
    // A delete returns its rows' old images, an insert or an update their new ones.
    if (plan.statement === 'delete') {
      assert(old)
      changes.push({ table: plan.table.id, kind: 'delete', old })
      continue
    }
    assert(now)
    if (inserted) changes.push({ table: plan.table.id, kind: 'insert', new: now })
    else changes.push({ table: plan.table.id, kind: 'update', old: old ?? assumedOld(now, plan), new: now })
  }
  return changes
}

function isAllNull(row: Row): boolean {
  return Object.values(row).every((value) => value === null)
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
    const old = imageOf(image, table)
    assert(old)
    getOrCreate(olds, keyOf(old), () => []).push(old)
  }
  const changes: Change[] = rows.map((row): Change => {
    const now = imageOf(row[plan.images.indexOf('new')], table)
    assert(now)
    const old = key.length > 0 ? olds.get(keyOf(now))?.pop() : undefined
    return old ? { table: table.id, kind: 'update', old, new: now } : { table: table.id, kind: 'insert', new: now }
  })
  for (const remaining of olds.values())
    for (const old of remaining) changes.push({ table: table.id, kind: 'delete', old })
  return changes
}

/** The row before an `UPDATE`, as far as Postgres < 18 tells: the columns it didn't assign kept their value, but for
 *  generated ones; none did when a trigger may change any. */
function assumedOld(now: Row, { table, assigned }: WritePlan): Row {
  const moved = assigned.some((column) => table.partitionKey.has(column))
  if (table.updateChangesOtherColumns || (moved && table.insertChangesOtherColumns)) return {}
  const kept = table.columns.filter((c) => !c.generated && !assigned.includes(c.name))
  return rowOf(kept.map((c) => [c.name, now[c.name]]))
}

function imageOf(text: string | null | undefined, table: Table): Row | undefined {
  if (typeof text !== 'string') return undefined
  const values = JSON.parse(text) as unknown[]
  return rowOf(table.columns.map((c, i) => [c.name, values[i] ?? null]))
}

/** The rows a foreign key's `ON DELETE CASCADE` deletes, found by the key of each deleted parent (what deleting them
 *  changes in turn is in `WritePlan.alsoWrites`), but those of the cascades `read`. */
function cascadedDeletes(plan: WritePlan, changes: Change[], read: Cascade[] = []): Change[] {
  const keys =
    plan.statement === 'delete'
      ? plan.table.referencedBy.filter((k) => k.onDelete === 'c' && k.column && !read.some((c) => c.key === k))
      : []
  const deletes: Change[] = []
  for (const { table, column, parentColumn } of keys) {
    // A key of one column names both.
    assert(column !== undefined)
    assert(parentColumn !== undefined)
    for (const change of changes) {
      if (change.kind !== 'delete') continue
      const old = { [column]: change.old[parentColumn] ?? null }
      deletes.push({ table, kind: 'delete', old, several: true })
    }
  }
  return deletes
}

/** The changes of the cascades `read`, from the images of their rows: each deleted, or its key set to `NULL` or to its
 *  default (unknown); and what the delete changes besides, as a whole: what their rows' triggers write, and the
 *  cascades not read. */
function cascadeChanges(
  cascades: NonNullable<WritePlan['cascades']>,
  read: { of: Cascade[]; rows: unknown[][][] },
): Change[] {
  const changes: Change[] = []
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
      // A cascade read is found by its key's one column.
      const { column } = key
      assert(column !== undefined)
      for (const image of images) {
        const old = rowOf(table.columns.map((c, i) => [c.name, image[i] ?? null]))
        if (write === 'delete') changes.push({ table: table.id, kind: 'delete', old })
        else {
          const { [column]: _, ...kept } = old
          changes.push({
            table: table.id,
            kind: 'update',
            old,
            new: key.onDelete === 'n' ? { ...kept, [column]: null } : kept,
          })
        }
      }
    }
  }
  walk(cascades.of)
  return [...changes, ...unknownChanges(also)]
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
  return {
    text: cascades.map((c, i) => `SELECT ${i} AS "${HIDDEN_PREFIX}c", ${c.read.text}`).join(' UNION ALL '),
    values: cascades.flatMap((c) => c.read.params.map((i) => values[i])),
    done: (rows) =>
      done(rows && cascades.map((_, i) => rows.filter((r) => Number(r[0]) === i).map((r) => JSON.parse(String(r[1]))))),
  }
}
