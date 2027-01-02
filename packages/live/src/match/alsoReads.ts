export { addAlsoReads, readsAny, readsTable, readsEverything }

import type { Table } from '../core/catalog.js'
import type { Analysis } from './readShape.js'

/** Adds the tables a read of `table` reads besides: a view's, its policies'. */
function addAlsoReads(table: Table, analysis: Analysis, seen = new Set<string>()): void {
  if (analysis.alsoReads === 'all' || seen.has(table.id)) return
  seen.add(table.id)
  if (table.alsoReads === 'all') return readsEverything(analysis)
  for (const id of table.alsoReads) {
    analysis.alsoReads.add(id)
    const other = analysis.catalog.tables.get(id)
    if (other) addAlsoReads(other, analysis, seen)
  }
}

/** A name that may mean any of `tables` (`Catalog.named()`): a change to any of them counts, and to any table when
 *  none is known. */
function readsAny(tables: Table[], analysis: Analysis): void {
  if (tables.length === 0) return readsEverything(analysis)
  for (const table of tables) {
    readsTable(table.id, analysis)
    addAlsoReads(table, analysis)
  }
}

function readsTable(id: string, analysis: Analysis): void {
  if (analysis.alsoReads !== 'all') analysis.alsoReads.add(id)
}

function readsEverything(analysis: Analysis): void {
  analysis.alsoReads = 'all'
}
