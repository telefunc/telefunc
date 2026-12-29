export { planWrite }

import type { Catalog, Column, Table } from '../../../core/catalog.js'
import { alsoWrites, cascadesOf } from '../../../core/effects.js'
import { quote, walk, type Node } from '../../../core/tree.js'
import { HIDDEN_PREFIX, WIDE, type TableSet } from '../../../core/vocabulary.js'
import { ofRows, type Plan, type WritePlan } from '../../../engine/plan.js'
import { namesHiddenColumns } from '../../../engine/planRead.js'
import { characterAt, spliceBytes, statementEnd } from '../sql.js'
import { writtenTables, type Names } from './writtenTables.js'

function planWrite(write: WritePlan['statement'], statement: Node, text: string | undefined, names: Names): Plan {
  const { catalog } = names
  const [node] = Object.values(statement) as [Node]
  const table = catalog.find(node.relation, names.searchPath)
  const upsert = node.onConflictClause?.action === 'ONCONFLICT_UPDATE'
  let assignments: Node[] | undefined
  if (write === 'update') assignments = node.targetList
  else if (upsert) assignments = node.onConflictClause.targetList
  const assigned = (assignments ?? []).map((t) => t.ResTarget.name as string)
  const writes = [write]
  if (upsert) writes.push('update')
  let also: TableSet = 'all'
  if (table) also = alsoWrites(table, writes, assigned, catalog)
  const oldName = oldNameOf(node)
  const hasOld = catalog.serverVersion >= 180000 && !namesTable(node, oldName)
  // Without its old row, `xmax` tells whether an upsert inserted, which it can't return for a row it routes to a partition.
  const routesUpsert = upsert && !hasOld && table !== undefined && table.partitionKey.size > 0
  // Sent as written when the catalog can't name what else it changes: the locks naming that name its table too.
  if (!table || !text || also === 'all' || routesUpsert || namesHiddenColumns(text, [table]))
    return { kind: 'unknownWrite', tables: ofRows(writtenTables(statement, names)), schemaChange: false }
  const target = quote(node.relation.alias?.aliasname ?? node.relation.relname)
  const images = imagesOf(write, upsert, hasOld)
  // A delete's `RETURNING` names the rows it deleted by the table's own name.
  let old = quote(oldName)
  if (write === 'delete') old = target
  const hidden = images.map(
    (image, i) => `${imageSql(image, { table, target, old, upsert })} AS "${HIDDEN_PREFIX}${i}"`,
  )
  const returning = node.returningClause?.exprs ?? node.returningList
  const hadReturning = Array.isArray(returning) && returning.length > 0
  const end = statementEnd(text)
  let appended = ` RETURNING ${hidden.join(', ')}`
  if (hadReturning) appended = `, ${hidden.join(', ')}`
  let cascades: WritePlan['cascades']
  if (write === 'delete') cascades = cascadesRead(table, target, catalog)
  return {
    kind: 'write',
    table,
    statement: write,
    text: spliceBytes(text, end, appended),
    hadReturning,
    images,
    assigned,
    alsoWrites: also,
    // The cascades' columns go after the images: at the end of `appended`.
    ...(cascades && { cascades: { ...cascades, at: characterAt(text, end) + appended.length } }),
  }
}

/** The cascades of deleting rows of `table`, named `target`; `undefined` without any. Each row's are aggregated: a
 *  column of their images, or `NULL`. */
function cascadesRead(table: Table, target: string, catalog: Catalog): WritePlan['cascades'] {
  const cascades = cascadesOf(table, catalog, {
    rows: (column) => `= ${target}.${quote(column)}`,
    read: (child, alias, from) => {
      return { text: `(SELECT json_agg(${rowValues(child, alias)}) ${from})::text`, params: [] }
    },
  })
  if (!cascades?.of.length) return undefined
  return cascades
}

/** One of `imagesOf()` as SQL: `target` and `old` name the row the write returns and the one it had. */
function imageSql(
  image: WritePlan['images'][number],
  { table, target, old, upsert }: { table: Table; target: string; old: string; upsert: boolean },
): string {
  // A row an upsert inserted has no deleting transaction yet.
  if (image === 'inserted') return `(${target}.xmax::text = '0')::text`
  if (image === 'new') return `to_json(${rowValues(table, target)})::text`
  const row = `to_json(${rowValues(table, old)})::text`
  if (!upsert) return row
  // `NULL` for a row an upsert inserted: no row, which `IS NULL` can't tell from a row of `NULL`s.
  return `CASE WHEN ${old}.* IS DISTINCT FROM NULL THEN ${row} END`
}

/** The categories of types whose values are never wide (`Column.category`): numbers, booleans, dates, intervals, network
 *  addresses, enums. */
const NARROW = 'NBDTIE'

/** An array of the values of `source`, a row of `table`, each as text: `false` for one past `WIDE`, unknown then
 *  (`rowOf()`). Its size is known without reading it, while sending it back would take longer than the write. */
function rowValues(table: Table, source: string): string {
  const mayBeWide = (column: Column) => !NARROW.includes(column.category) && column.type !== 'uuid'
  const valueOf = (column: Column) => `${source}.${quote(column.name)}`
  // Typed: a table without columns gives an empty array.
  if (!table.columns.some(mayBeWide))
    return `ARRAY[${table.columns.map((c) => `${valueOf(c)}::text`).join(', ')}]::text[]`
  const values = table.columns.map((column) => {
    const value = `to_json(${valueOf(column)}::text)`
    if (!mayBeWide(column)) return value
    return `CASE WHEN pg_column_size(${valueOf(column)}) > ${WIDE} THEN 'false' ELSE ${value} END`
  })
  return `ARRAY[${values.join(', ')}]::json[]`
}

/** The name of the old row in a write's `RETURNING`: `old`, unless `RETURNING WITH (OLD AS o)` names it `o`. */
function oldNameOf(node: Node): string {
  const options = (node.returningClause?.options ?? []) as Node[]
  const named = options.find((o) => o.ReturningOption.option === 'RETURNING_OPTION_OLD')
  return named?.ReturningOption.value ?? 'old'
}

/** Whether a write calls a table of its own `name`, which then means that table in its `RETURNING`. */
function namesTable({ relation, fromClause }: Node, name: string): boolean {
  let found = false
  walk({ relation, fromClause }, (key, value) => {
    if (key === 'SelectStmt') return false
    if ((value.alias?.aliasname ?? value.relname ?? value.aliasname) === name) found = true
    // An alias hides the names in what it names.
    return !value.alias
  })
  return found
}

/** The images of its rows a write returns: a delete's old row, the new row of others, and an update's old row too where
 *  the write can name it (`hasOld`), or else whether an upsert inserted. */
function imagesOf(write: WritePlan['statement'], upsert: boolean, hasOld: boolean): WritePlan['images'] {
  if (write === 'delete') return ['old']
  const images: WritePlan['images'] = ['new']
  if (hasOld && (write === 'update' || upsert)) images.push('old')
  if (!hasOld && upsert) images.push('inserted')
  return images
}
