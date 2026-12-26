export { instrument, SEED_LIMIT }

// How a read is bounded by its result: the hidden columns appended to its select list, and the queries run right after
// it. Each hidden column is made with what reads it, so the matcher reads each by its index.

import type { Column, Table } from '../core/catalog.js'
import { quote, type Node } from '../core/tree.js'
import { assert } from '../util/assert.js'
import type { ValueSource } from './condition.js'
import type {
  Alias,
  Correlation,
  HiddenColumn,
  Join,
  ReadShape,
  Route,
  Scoped,
  ScopedCorrelation,
  ScopedJoin,
  ScopedRead,
} from './readShape.js'
import { analyzeTally } from './tallyShape.js'

const SEED_LIMIT = 100

/** The read's shape, with its hidden columns: its result keys when it returns rows of its tables, else a tally's
 *  counts, when it is one. */
function instrument(read: ScopedRead): ReadShape {
  const shape = read.rows ? resultKeys(read, read.rows) : tallied(read)
  // Every operand is known once the whole statement is analyzed.
  return { ...shape, operandQuery: read.operands.query() }
}

/** A read returning rows: hidden columns carry the keys of its rows, and of the rows each depends on. */
function resultKeys(read: ScopedRead, rows: NonNullable<ScopedRead['rows']>): ReadShape {
  const { dialect } = read.catalog
  const operands = read.operands.list
  const hiddenColumns: HiddenColumn[] = []
  const add = (expression: string, column?: Column) => {
    const known = hiddenColumns.findIndex((hidden) => hidden.expression === expression)
    if (known !== -1) return known
    return hiddenColumns.push({ expression, column }) - 1
  }
  const hidden = (alias: Scoped, column: Column) =>
    add(dialect.text(`${quote(alias.name)}.${quote(column.name)}`, column), column)
  const correlation = ({ column, parent, parentColumn }: ScopedCorrelation): Correlation => ({
    column,
    parentColumn,
    hidden: hidden(parent, parentColumn),
  })
  const seeds = new Set<number>()
  const join = ({ column, partner, partnerColumn, referenced }: ScopedJoin): { partner: Scoped; join: Join } => {
    if (partner.role !== 'top')
      return { partner, join: { column, partnerColumn, referenced, hidden: undefined, seed: undefined } }
    const joinHidden = hidden(partner, partnerColumn)
    const routes = partner.routes.filter((r) => !r.derived)
    const seed = routes.length > 0 ? add(seedOf(partner, partnerColumn, routes, read)) : undefined
    if (seed !== undefined) seeds.add(seed)
    return { partner, join: { column, partnerColumn, referenced, hidden: joinHidden, seed } }
  }

  let distinct: ReadShape['distinct']
  if (rows.distinct) {
    // A function of the distinct columns: it leaves which rows are distinct as it was.
    const [alias] = read.aliases
    assert(alias)
    const partition = rows.distinct.map((c) => `${quote(alias.name)}.${quote(c.name)}`).join(', ')
    distinct = {
      columns: rows.distinct.map((column) => ({ column, hidden: hidden(alias, column) })),
      countHidden: add(dialect.text(`count(*) OVER (PARTITION BY ${partition})`)),
    }
  }
  const primaryKeys = new Map<Scoped, { column: Column; hidden: number }[]>()
  for (const alias of read.aliases) {
    if (alias.role !== 'top') continue
    const columns = distinct ? [] : alias.table.primaryKey.map((name) => columnNamed(alias.table, name))
    primaryKeys.set(
      alias,
      columns.map((column) => ({ column, hidden: hidden(alias, column) })),
    )
  }
  const instrumented = read.aliases.map((alias) => ({
    alias,
    correlations: alias.correlations.map(correlation),
    partners: alias.partners.map(correlation),
    countHidden: alias.countQuery === undefined ? undefined : add(alias.countQuery),
    joins: alias.joins.map(join),
  }))
  const joins = instrumented.flatMap((i) => i.joins)

  const aliases = new Map<Scoped, Alias>()
  for (const { alias, correlations, partners, countHidden, joins: own } of instrumented) {
    const of = commonOf(alias)
    if (alias.role === 'top') {
      const seeded = joins.flatMap(({ partner, join }) =>
        partner === alias && join.seed !== undefined ? [{ column: join.partnerColumn, seed: join.seed }] : [],
      )
      const primaryKey = primaryKeys.get(alias)
      assert(primaryKey)
      aliases.set(alias, { ...of, role: 'top', primaryKey, partners, joins: own.map((j) => j.join), seeds: seeded })
    } else if (alias.role === 'child') aliases.set(alias, { ...of, role: 'child', correlations })
    // An `EXISTS` table has its one correlation, and its subquery (`analyzeExists()`).
    else if (alias.role === 'exists') {
      const [correlation] = correlations
      assert(correlation)
      assert(countHidden !== undefined)
      aliases.set(alias, { ...of, role: 'exists', correlation, countHidden })
    } else if (alias.role === 'anti') {
      const [correlation] = correlations
      assert(correlation)
      aliases.set(alias, { ...of, role: 'anti', correlation })
    } else aliases.set(alias, { ...of, role: 'other' })
  }
  const sort = rows.sort?.map(({ alias, column, descending, nullsFirst }) => {
    const sorted = aliases.get(alias)
    assert(sorted)
    return { alias: sorted, column, descending, nullsFirst, hidden: hidden(alias, column) }
  })
  const shape: ReadShape = {
    aliases: [...aliases.values()],
    alsoReads: read.alsoReads,
    hiddenColumns,
    operands,
    limit: rows.limit,
    offset: rows.offset,
    sort,
    distinct,
  }
  if (seeds.size === 0) return shape
  // The same row of hidden columns, with only the seeds.
  const seedRow = hiddenColumns.map(({ expression }, i) => (seeds.has(i) ? expression : 'NULL'))
  return { ...shape, state: { ...dialect.bindParams(`SELECT ${seedRow.join(', ')}`), onlyWhenEmpty: true } }
}

/** Any other read: decided by how many matching rows have which values, when it is a tally (`analyzeTally()`), or
 *  changed by any write to a matching row. */
function tallied(read: ScopedRead): ReadShape {
  const aliases = new Map<Scoped, Alias>()
  for (const alias of read.aliases) aliases.set(alias, { ...commonOf(alias), role: 'other' })
  const shape: ReadShape = {
    aliases: [...aliases.values()],
    alsoReads: read.alsoReads,
    hiddenColumns: [],
    operands: read.operands.list,
  }
  const { text, catalog, operands } = read
  if (!text) return shape
  const tableOf = (select: Node) => {
    const alias = read.tableOf(select)
    return alias && aliases.get(alias)
  }
  const { dialect, aggregates } = catalog
  const context = { text, dialect, aggregates, aliases: shape.aliases, tableOf, columnOf: read.columnOf, operands }
  const tally = analyzeTally(read.select, context)
  if (!tally) return shape
  return {
    ...shape,
    tally: tally.shape,
    hiddenColumns: tally.hiddenColumns.map((expression) => ({ expression, column: undefined })),
    hiddenAt: tally.hiddenAt,
    state: { ...dialect.bindParams(tally.query), onlyWhenEmpty: false },
  }
}

/** What an alias of any role has, as the scopes found it. */
function commonOf({ name, table, nullable, condition, routes, referenced }: Scoped) {
  return { name, table, nullable, condition, routes, referenced }
}

/** The distinct `column` values of `alias`'s rows its `routes` allow, as a JSON array; up to `SEED_LIMIT + 1`. */
function seedOf(alias: Scoped, column: Column, routes: Route[], read: ScopedRead): string {
  const { dialect } = read.catalog
  const operands = read.operands.list
  const name = quote(alias.name)
  const expressionOf = (index: number) => {
    const operand = operands[index]
    assert(operand)
    return operand.expression
  }
  const value = (source: ValueSource) => (source.kind === 'operand' ? expressionOf(source.index) : 'NULL')
  const where = routes.map((route) =>
    route.kind === 'anyOf'
      ? `${name}.${quote(route.column.name)} = ANY(${expressionOf(route.anyOf)})`
      : `${name}.${quote(route.column.name)} IN (${route.values.map(value).join(', ')})`,
  )
  const values = `SELECT DISTINCT ${dialect.text(`${name}.${quote(column.name)}`, column)} AS "v" FROM ${alias.table.sqlName} AS ${name} WHERE ${where.join(' AND ')} LIMIT ${SEED_LIMIT + 1}`
  return `(SELECT ${dialect.jsonAgg('"v"')} FROM (${values}) AS "__live_seed")`
}

/** The column `name` of `table`, one its catalog lists. */
function columnNamed(table: Table, name: string): Column {
  const column = table.column.get(name)
  assert(column)
  return column
}
