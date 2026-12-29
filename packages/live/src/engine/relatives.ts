export { withRelatives }

// A partition's rows are rows of the table it is a part of, and a table's rows are rows of the one it inherits.

import type { Catalog, Table } from '../core/catalog.js'
import { coarsen, PRECISION_BUDGET, type Change } from '../core/vocabulary.js'

/** `changes`, each also as a change to the tables its table's rows are rows of too (`Table.ancestors`), or may be
 *  (`Table.descendants`), by the columns of the same names; past `PRECISION_BUDGET` of them, as changes to any row of
 *  their tables. */
function withRelatives(changes: Change[], catalog: Catalog): Change[] {
  const told: Change[] = []
  for (const change of changes) {
    for (const each of toldOf(change, catalog)) told.push(each)
    if (told.length > PRECISION_BUDGET) return coarsen(changes).flatMap((coarse) => toldOf(coarse, catalog))
  }
  return told
}

/** `change`, and what it is to each of the tables related to its own. */
function toldOf(change: Change, catalog: Catalog): Change[] {
  const table = catalog.tables.get(change.table)
  if (!table) return [change]
  const inDescendants = toldToPartitions(change, table)
  return [
    change,
    ...[...table.ancestors].map((id) => ({ ...change, table: id })),
    ...[...table.descendants].flatMap((id) => inDescendants.map((each) => ({ ...each, table: id }))),
  ]
}

/** What `change` to `table` is to each of its partitions. */
function toldToPartitions(change: Change, table: Table): Change[] {
  if (mayMove(change, table)) return asMoved(change)
  return [change]
}

type Update = Change & { kind: 'update' }

/** Whether `change` may move its row from one of `table`'s partitions to another. */
function mayMove(change: Change, table: Table): change is Update {
  if (change.kind !== 'update') return false
  const { old, new: now } = change
  return [...table.partitionKey].some((column) => old[column] === undefined || old[column] !== now[column])
}

/** A row moved between two partitions: it leaves one and enters the other. */
function asMoved({ table, old, new: now }: Update): Change[] {
  return [
    { table, kind: 'delete', old },
    { table, kind: 'insert', new: now },
  ]
}
