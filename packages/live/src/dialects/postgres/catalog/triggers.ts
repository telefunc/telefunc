export { changesNewRow, triggerAndRuleWrites }

import type { Catalog, Table, Write } from '../../../core/catalog.js'
import type { Node, RangeVar } from '../../../core/tree.js'
import type { TableSet } from '../../../core/vocabulary.js'
import { assert } from '../../../util/assert.js'
import { parseStatements } from '../sql.js'
import { statementsOfBody, tablesWrittenBy } from './functionBodies.js'
import type { CatalogRow } from './query.js'

// `pg_trigger.tgtype` bits
const TRIGGER_ROW = 1
const TRIGGER_BEFORE = 2
const TRIGGER_INSERT = 4
const TRIGGER_DELETE = 8
const TRIGGER_UPDATE = 16
const TRIGGER_TRUNCATE = 32
const TRIGGER_EVENTS: [bit: number, write: Write][] = [
  [TRIGGER_INSERT, 'insert'],
  [TRIGGER_DELETE, 'delete'],
  [TRIGGER_UPDATE, 'update'],
  [TRIGGER_TRUNCATE, 'truncate'],
]
/** `pg_rewrite.ev_type` */
const RULE_EVENTS: Record<string, Write> = { '2': 'update', '3': 'insert', '4': 'delete' }

/** Whether a `BEFORE` row trigger of `t` on `write` may change the row written. */
function changesNewRow(t: CatalogRow['tables'][number], write: 'insert' | 'update'): boolean {
  const bits = TRIGGER_ROW | TRIGGER_BEFORE | (write === 'insert' ? TRIGGER_INSERT : TRIGGER_UPDATE)
  return (t.triggers ?? []).some(([type]) => (type & bits) === bits)
}

/** What `t`'s triggers and rules write, by the write firing them. */
function triggerAndRuleWrites(
  t: CatalogRow['tables'][number],
  anySchema: (table: RangeVar) => Table[],
  catalog: Catalog,
): [Write, TableSet][] {
  const writes: [Write, TableSet][] = []
  for (const [type, language, definition] of t.triggers ?? []) {
    // A trigger resolves names with the `search_path` of the session that fires it: any schema's table may be meant.
    const statements = statementsOfBody(language, definition)?.statements ?? null
    const written = tablesWrittenBy(statements, anySchema, catalog)
    for (const [bit, write] of TRIGGER_EVENTS) if (type & bit) writes.push([write, written])
  }
  for (const [event, definition] of t.rules ?? []) {
    // The query leaves out `SELECT` rules, a view's.
    const write = RULE_EVENTS[event]
    assert(write)
    // Printed for the loading session: its `search_path` resolves them.
    writes.push([write, tablesWrittenByRule(definition, catalog)])
  }
  return writes
}

/** What a rule writes besides its table: what its `DO ALSO` actions write. Every table for a `DO INSTEAD` rule, whose
 *  write's `RETURNING` becomes the rule's, which a widened one can't match. */
function tablesWrittenByRule(definition: string, catalog: Catalog): TableSet {
  const rule = parseStatements(definition)?.[0]?.RuleStmt
  if (!rule || rule.instead) return 'all'
  const named = (table: RangeVar) => catalog.named(table, catalog.defaultSearchPath)
  return tablesWrittenBy((rule.actions ?? []) as Node[], named, catalog)
}
