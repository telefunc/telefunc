export { writtenRows, conflictingRows, conflictTargetOf }

import type { Catalog, Table } from '../../../core/catalog.js'
import { topLevel, type StatementToken } from '../../../core/dialect.js'
import { quote, sqlString } from '../../../core/tree.js'
import { assert } from '../../../util/assert.js'
import type { Ast } from '../parser.js'
import { identifier, lastName, variant } from '../ast.js'
import { tokensOf } from '../tokens.js'

/** The rows an `UPDATE` or a `DELETE` of `table` writes, named in its own words (`AS a WHERE …`), unless it has more
 *  than a `WHERE` (an update's `FROM`, `ORDER BY`, `LIMIT`) or its `WHERE` calls a volatile function, which a second
 *  read could answer otherwise. */
function writtenRows(statement: Ast, text: string, table: Table, catalog: Catalog): string | undefined {
  const [kind, write] = variant(statement)
  if ((kind === 'Update' && write.from) || write.limit || write.order_by?.length) return undefined
  const tokens = tokensOf(text)
  let where: number | undefined
  let end = tokens.length
  for (const [i, token] of topLevel(tokens)) {
    if (token.word === 'where') where = i
    else if (where !== undefined && (token.text === ';' || token.word === 'returning')) {
      end = i
      break
    }
  }
  let condition: StatementToken[] = []
  if (where !== undefined) condition = tokens.slice(where, end)
  if (condition.some((t, i) => t.word && catalog.volatileFunctions.has(t.word) && condition[i + 1]?.text === '('))
    return undefined
  let written = write.table
  if (kind === 'Delete') [written] = write.from.WithFromKeyword ?? write.from.WithoutKeyword
  const { alias } = written.relation.Table
  let named = table.sqlName
  if (alias) named += ` AS ${quote(identifier(alias.name))}`
  const [first] = condition
  const last = condition.at(-1)
  if (!first || !last) return named
  return `${named} ${text.slice(first.start, last.end)}`
}

/** The columns of an upsert's conflict target, `undefined` when it names none or has a `WHERE` of its own. */
function conflictTargetOf(write: Ast): string[] | undefined {
  const target = write.on.OnConflict.conflict_target?.Columns
  if (!target || target.predicate) return undefined
  return target.columns.map(identifier)
}

/** The rows an upsert of `VALUES` conflicts with, by the columns of its conflict target: each value a parameter or a
 *  literal. */
function conflictingRows(write: Ast, table: Table): string | undefined {
  const target = conflictTargetOf(write)
  const rows = write.source?.body?.Values?.rows as Ast[] | undefined
  if (!target || !rows || write.source.order_by || write.source.limit_clause) return undefined
  let columns = (write.columns as Ast[][]).map(lastName)
  if (columns.length === 0) columns = table.columns.filter((c) => !c.generated).map((c) => c.name)
  const at = target.map((column) => columns.indexOf(column))
  if (at.includes(-1)) return undefined
  const values = rows.map((row) =>
    at.map((i) => {
      const expression = (row.content as Ast[])[i]
      assert(expression)
      return literalOf(expression)
    }),
  )
  if (values.flat().includes(undefined)) return undefined
  const keys = target.map(quote).join(', ')
  const tuples = values.map((row) => `(${row.join(', ')})`).join(', ')
  return `${table.sqlName} WHERE (${keys}) IN (VALUES ${tuples})`
}

/** A parameter or a literal value, as written. */
function literalOf(expression: Ast): string | undefined {
  const value = expression.Value?.value
  if (typeof value?.Placeholder === 'string') return value.Placeholder
  if (value?.Number) return String(value.Number[0])
  if (typeof value?.SingleQuotedString === 'string') return sqlString(value.SingleQuotedString)
  if (value === 'Null') return 'NULL'
  return undefined
}
