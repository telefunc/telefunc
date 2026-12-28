export { planWrite }

import type { Catalog, Table, Written } from '../../../core/catalog.js'
import { alsoWrites, cascadesOf, tablesChangedBy } from '../../../core/effects.js'
import { quote } from '../../../core/tree.js'
import { HIDDEN_PREFIX, type TableSet } from '../../../core/vocabulary.js'
import type { Plan, PositionalWrite, UnknownWritePlan, WritePlan } from '../../../engine/plan.js'
import { namesHiddenColumns } from '../../../engine/planRead.js'
import { SQLITE } from '../dialect.js'
import type { Ast } from '../parser.js'
import { lastName, variant, writeTarget } from '../ast.js'
import { positionally } from './positionally.js'
import { conflictTargetOf, conflictingRows, writtenRows } from './writtenRows.js'

/** A write: its rows and those of its triggers and foreign keys are in the connection's change log, or, without one
 *  (D1), its `RETURNING` gives its rows. What `REPLACE` deletes is in neither: its tables count as changed whole. */
function planWrite(statement: Ast, text: string | undefined, catalog: Catalog): Plan {
  const target = writeTarget(statement)
  const table = target && catalog.find(target, catalog.defaultSearchPath)
  // A write to a table the catalog can't name may write any.
  if (!table) {
    if (catalog.changeLog) return { kind: 'logged', tables: 'all', also: 'all' }
    return { kind: 'unknownWrite', tables: 'all', schemaChange: false }
  }
  const [, write] = variant(statement)
  const whole = tablesChangedBy([[table.id, undefined]], catalog)
  const replaces = write.or === 'Replace' || table.conflictReplace === true
  if (catalog.changeLog) {
    let also = whole
    if (!replaces && !table.virtual) also = unloggedBy(whole, catalog)
    return { kind: 'logged', tables: whole, also }
  }
  let plan: WritePlan | UnknownWritePlan = { kind: 'unknownWrite', tables: whole, schemaChange: false }
  if (!replaces && text && !table.virtual && !table.isView && !namesHiddenColumns(text, [table]))
    plan = widenedWrite(statement, text, table, catalog) ?? plan
  if (failureKeeps(write, whole, catalog)) return plan
  return { ...plan, undoneByFailure: true }
}

/** The tables the triggers of `tables` may change unlogged (`Table.alsoUnlogged`), and those writing them changes. */
function unloggedBy(tables: TableSet, catalog: Catalog): TableSet {
  const unlogged: Written[] = []
  let ids: Iterable<string> = catalog.tables.keys()
  if (tables !== 'all') ids = tables
  for (const id of ids) {
    const also = catalog.tables.get(id)?.alsoUnlogged ?? new Set()
    if (also === 'all') return 'all'
    for (const written of also) unlogged.push([written, undefined])
  }
  return tablesChangedBy(unlogged, catalog)
}

/** Whether `write`, failing, may keep the rows it changed before: under an `OR FAIL` of its own, a `FAIL` conflict
 *  clause or a `RAISE(FAIL)` of a table it may write, or in a table whose writes aren't undone with it (a virtual
 *  table's). Any other failure undoes the statement. */
function failureKeeps(write: Ast, tables: TableSet, catalog: Catalog): boolean {
  if (write.or === 'Fail' || tables === 'all') return true
  return [...tables].some((id) => {
    const table = catalog.tables.get(id)
    return !table || table.virtual === true || table.failKeepsChanges === true
  })
}

const WRITES = { Insert: 'insert', Update: 'update', Delete: 'delete' } as const

/** `statement` with an image of each row it writes appended to its `RETURNING` list: the new row, or the deleted one.
 *  An `UPDATE`'s old rows, and the rows an upsert conflicts with, are read first when its rows can be named the same
 *  way (`readsFirst`); otherwise an `UPDATE`'s assigned columns had unknown values, as on Postgres 17, and an upsert,
 *  whose `RETURNING` doesn't tell an inserted row from an updated one, counts its table whole. */
function widenedWrite(statement: Ast, text: string, table: Table, catalog: Catalog): WritePlan | undefined {
  const [kind, write] = variant(statement)
  const written = WRITES[kind as keyof typeof WRITES]
  const update = write.on?.OnConflict?.action?.DoUpdate
  if (write.on && !update && write.on.OnConflict?.action !== 'DoNothing') return undefined
  const assigned = assignedBy(update ?? write)
  if (!assigned) return undefined
  const writes: WritePlan['statement'][] = [written]
  if (update) writes.push('update')
  const also = alsoWrites(table, writes, assigned, catalog)
  if (also === 'all') return undefined
  // `UPDATE t AS a … RETURNING a.x` fails: the image names its columns bare.
  const texts = table.columns.map((c) => SQLITE.text(quote(c.name), c))
  const image = `json_array(${texts.join(', ')}) AS "${HIDDEN_PREFIX}0"`
  let where: string | undefined
  if (written !== 'insert') where = writtenRows(statement, text, table, catalog)
  else if (update) where = conflictingRows(write, table)
  if (update && where === undefined) return undefined
  // A delete's cascades, read first: SQLite runs its `RETURNING` subqueries after them.
  let cascades: WritePlan['cascades']
  if (written === 'delete' && where !== undefined) cascades = cascadesFrom(where, table, catalog)
  const hadReturning = write.returning?.length > 0
  let appended = ` RETURNING ${image}`
  if (hadReturning) appended = `, ${image}`
  const sent = SQLITE.bindParams(SQLITE.insertAt(text, SQLITE.statementEnd(text), appended))
  let cut: PositionalWrite | undefined
  return {
    kind: 'write',
    table,
    statement: written,
    text: sent.text,
    params: sent.params,
    hadReturning,
    images: imagesOf(written),
    assigned,
    alsoWrites: also,
    alsoWritesPerRow: true,
    positional: () => (cut ??= positionally(write, text, table, image)),
    ...(where !== undefined &&
      written !== 'delete' && { readsFirst: SQLITE.bindParams(`SELECT ${image} FROM ${where}`) }),
    ...(update && { conflictTarget: conflictTargetOf(write) }),
    ...(cascades && cascades.of.length > 0 && { cascades }),
  }
}

/** The image of its rows a write returns: a delete's old row, the new row of others. */
function imagesOf(write: WritePlan['statement']): WritePlan['images'] {
  if (write === 'delete') return ['old']
  return ['new']
}

/** The columns an `UPDATE`'s `SET`, or an upsert's, assigns; `undefined` when one isn't named. */
function assignedBy(write: Ast): string[] | undefined {
  const assigned: string[] = []
  for (const { target } of write.assignments ?? ([] as Ast[])) {
    let columns = target.Tuple as Ast[][] | undefined
    if (target.ColumnName) columns = [target.ColumnName]
    if (!columns) return undefined
    for (const name of columns) assigned.push(lastName(name))
  }
  return assigned
}

/** The cascades of deleting the rows `where` names, each read by a query of ours first. */
function cascadesFrom(where: string, table: Table, catalog: Catalog): ReturnType<typeof cascadesOf> {
  return cascadesOf(table, catalog, {
    rows: (column) => `IN (SELECT ${quote(column)} FROM ${where})`,
    read: (child, alias, from) => {
      const columns = child.columns.map((c) => SQLITE.text(`${alias}.${quote(c.name)}`, c))
      const text = `json_array(${columns.join(', ')}) AS "${HIDDEN_PREFIX}i" ${from}`
      return { text, params: SQLITE.bindParams(text).params }
    },
  })
}
