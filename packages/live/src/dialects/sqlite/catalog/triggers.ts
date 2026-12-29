export { addTrigger }

import { union, type Catalog, type Table } from '../../../core/catalog.js'
import { tablesChangedBy } from '../../../core/effects.js'
import type { TableSet } from '../../../core/vocabulary.js'
import { variant, writeTarget } from '../ast.js'
import { parseSqlite, type Ast } from '../parser.js'
import { wordsAfter, wordsOf } from './definitions.js'

/** What `table`'s trigger `sql` writes, and how. */
function addTrigger(table: Table, sql: string, catalog: Catalog): void {
  const { events, written, unlogged } = triggerOf(sql, catalog)
  if (wordsAfter(wordsOf(sql), 'raise').includes('fail')) table.failKeepsChanges = true
  table.alsoUnlogged = union([table.alsoUnlogged ?? new Set(), unlogged])
  for (const write of events) table.alsoWrites[write] = union([table.alsoWrites[write], written])
  if (events.includes('update') && written !== 'all' && written.has(table.id)) table.updateChangesOtherColumns = true
}

/** The writes that fire a trigger, the tables its statements write, and those of them the change log may not tell
 *  (`Table.alsoUnlogged`): `'all'` when that can't be told. */
function triggerOf(
  sql: string,
  catalog: Catalog,
): { events: ('insert' | 'update' | 'delete')[]; written: TableSet; unlogged: TableSet } {
  const trigger = parseSqlite(sql)?.statements[0]?.CreateTrigger
  const statements = trigger?.statements?.BeginEnd?.statements as Ast[] | undefined
  if (!statements) return { events: ['insert', 'update', 'delete'], written: 'all', unlogged: 'all' }
  const events = (trigger.events as Ast[]).map((e) => variant(e)[0].toLowerCase() as 'insert' | 'update' | 'delete')
  const written = new Set<string>()
  const unlogged = new Set<string>()
  for (const body of statements) {
    if (body.Query) continue
    const target = writeTarget(body)
    const table = target && catalog.find(target, catalog.defaultSearchPath)
    if (!table) return { events, written: 'all', unlogged: 'all' }
    written.add(table.id)
    const replaces = variant(body)[1].or === 'Replace' || table.conflictReplace
    if (replaces || table.virtual) unlogged.add(table.id)
  }
  return {
    events,
    written: tablesChangedBy(
      [...written].map((id) => [id, undefined]),
      catalog,
    ),
    unlogged,
  }
}
