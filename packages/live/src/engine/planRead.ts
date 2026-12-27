export { planRead, namesHiddenColumns, writesReached }

import { callsVolatile, union, type Catalog, type Table } from '../core/catalog.js'
import { walk, type Node } from '../core/tree.js'
import { HIDDEN_PREFIX, type TableSet } from '../core/vocabulary.js'
import { instrument } from '../match/instrument.js'
import { analyzeRead, type ReadShape } from '../match/readShape.js'
import type { ReadPlan } from './plan.js'

function planRead(
  select: Node,
  text: string | undefined,
  catalog: Catalog,
  searchPath: readonly string[] | undefined,
): ReadPlan {
  const shape = instrument(analyzeRead(select, { catalog, searchPath, text }))
  const shareable = !callsVolatile(select, catalog) && !reachesVolatile(shape, catalog) && !samplesAnew(select)
  const tables = shape.aliases.map((alias) => alias.table)
  if (shape.hiddenColumns.length === 0 || !text || namesHiddenColumns(text, tables))
    return { kind: 'read', shape, liveText: undefined, shareable }
  const { dialect } = catalog
  const splices = shape.hiddenAt ?? [
    // `SELECT FROM t` has no list to append to.
    { from: select.targetList && dialect.topLevelFrom(text), columns: shape.hiddenColumns.map((c) => c.expression) },
  ]
  const placed: { from: number; columns: string[] }[] = []
  for (const { from, columns } of splices) {
    if (from === undefined) return { kind: 'read', shape, liveText: undefined, shareable }
    placed.push({ from, columns })
  }
  let liveText = text
  // From the last: a splice leaves the byte offsets before it as they were.
  for (const { from, columns } of placed.toSorted((a, b) => b.from - a.from)) {
    const hidden = columns.map((expression, i) => `${expression} AS "${HIDDEN_PREFIX}${i}"`)
    liveText = dialect.insertAt(liveText, from, `, ${hidden.join(', ')} `)
  }
  return { kind: 'read', shape, liveText, shareable }
}

/** Whether a statement's own columns may have the names of the hidden columns it would be sent with: its text names
 *  one (`v AS "__live_0"`), or a table it reads has one (`*`). A row holds one value per name: ours would take theirs. */
function namesHiddenColumns(text: string, tables: readonly Table[]): boolean {
  if (text.toLowerCase().includes(HIDDEN_PREFIX)) return true
  return tables.some((table) => table.columns.some((column) => column.name.startsWith(HIDDEN_PREFIX)))
}

/** The tables a read reaches: its own and those its views and policies read, or every table when what it reads isn't
 *  known. */
function tablesReached(shape: ReadShape, catalog: Catalog): Table[] {
  if (shape.alsoReads === 'all') return [...catalog.tables.values()]
  const reached = [...shape.aliases.map((alias) => alias.table.id), ...shape.alsoReads]
  return reached.flatMap((id) => catalog.tables.get(id) ?? [])
}

/** Whether a read samples a table without `REPEATABLE`: two runs may keep different rows. */
function samplesAnew(select: Node): boolean {
  let anew = false
  walk(select, (key, value) => {
    if (key === 'RangeTableSample' && !value.repeatable) anew = true
  })
  return anew
}

/** Whether a read may call a volatile function through what it reads: a view or a policy calling one (`Table.volatile`). */
function reachesVolatile(shape: ReadShape, catalog: Catalog): boolean {
  return tablesReached(shape, catalog).some((table) => table.volatile)
}

/** What a read writes through what it reads: a view or a policy calling a volatile function that writes
 *  (`Table.writes`). */
function writesReached(shape: ReadShape, catalog: Catalog): TableSet | undefined {
  const writes = tablesReached(shape, catalog).flatMap((table) => table.writes ?? [])
  if (writes.length === 0) return undefined
  return union(writes)
}
