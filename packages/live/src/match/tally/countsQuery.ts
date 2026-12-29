export { countsQuery }

import type { Column } from '../../core/catalog.js'
import type { Dialect } from '../../core/dialect.js'
import { unionAll } from '../../core/tree.js'
import { hasCanonicalText } from '../../core/types.js'
import { PRECISION_BUDGET } from '../../core/vocabulary.js'
import { columnSql } from '../columns.js'
import type { Alias } from '../readShape.js'
import type { GroupsShape, Measure, TallyShape } from './shape.js'

/** The query counting the rows of `shape`: `[part, ...texts]` as JSON, and a count; `froms`: each `FROM … WHERE …`. */
function countsQuery(shape: TallyShape, froms: string[], dialect: Dialect): string {
  return `${unionAll(partsOf(shape, froms, dialect))} LIMIT ${PRECISION_BUDGET + 1}`
}

function partsOf(shape: TallyShape, froms: string[], dialect: Dialect): string[] {
  if (shape.kind === 'set') return setParts(shape.sources, froms, dialect)
  return groupParts(shape, froms, dialect)
}

/** Part `i`: the rows of source `i`, by their output. */
function setParts(sources: { alias: Alias; columns: Column[] }[], froms: string[], dialect: Dialect): string[] {
  return sources.map(({ alias, columns }, i) => {
    const texts = columns.map((column) => dialect.text(columnSql(alias, column), column))
    return counted([`'${i}'`, ...texts], froms[i], dialect)
  })
}

/** Part 0: the rows of each group; part `i + 1`: the values measure `i` reads, by group. */
function groupParts(shape: GroupsShape, [from]: string[], dialect: Dialect): string[] {
  const { alias, groupBy, measures, countsRows } = shape
  const textOf = (column: Column) => dialect.text(columnSql(alias, column), column)
  const groups = groupBy.map(textOf)
  const parts: string[] = []
  if (countsRows) parts.push(counted([`'0'`, ...groups], from, dialect))
  for (const [i, measure] of measures.entries()) {
    const part = `'${i + 1}'`
    const { kind, column } = measure
    if (kind === 'min' || kind === 'max') parts.push(extremePart(part, measure, shape, from, dialect))
    else parts.push(counted([part, ...groups, textOf(column)], from, dialect))
  }
  return parts
}

function counted(texts: string[], from: string | undefined, dialect: Dialect): string {
  return `SELECT ${dialect.jsonArray(texts)}, ${dialect.text('count(*)')} ${from} GROUP BY 1`
}

/** The rows having the `min` or `max` of their group. Without groups, an index the read finds it with finds them too. */
function extremePart(
  part: string,
  { kind, column }: Measure,
  { alias, groupBy }: GroupsShape,
  from: string | undefined,
  dialect: Dialect,
): string {
  const value = columnSql(alias, column)
  const text = dialect.text('value', column)
  if (groupBy.length === 0) {
    const rows = `FROM (SELECT ${value} AS value ${from}) AS counted WHERE value = (SELECT ${kind}(${value}) ${from})`
    return counted([part, text], rows, dialect)
  }
  const groups = groupBy.map((column, i) => ({ column, sql: columnSql(alias, column), name: `group${i}` }))
  const by = groups.map(({ column, sql }) => {
    // Rows of one group whose texts differ (`1.0` and `1.00`) each tell theirs.
    if (!hasCanonicalText(column)) return dialect.text(sql, column)
    return sql
  })
  const furthest = `${kind}(${value}) OVER (PARTITION BY ${by.join(', ')}) AS furthest`
  const columns = [...groups.map(({ sql, name }) => `${sql} AS ${name}`), `${value} AS value`, furthest]
  const rows = `FROM (SELECT ${columns.join(', ')} ${from}) AS counted WHERE value = furthest`
  return counted([part, ...groups.map(({ column, name }) => dialect.text(name, column)), text], rows, dialect)
}
