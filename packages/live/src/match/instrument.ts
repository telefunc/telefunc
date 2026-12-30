export { instrument, SEED_LIMIT }

// How a read is bounded by its result: the hidden columns appended to its select list, and the queries run right after
// it. Each hidden column is made with what reads it, so the matcher reads each by its index.

import type { Column, Table } from '../core/catalog.js'
import { quote, type Node } from '../core/tree.js'
import { assert } from '../util/assert.js'
import type { Operand } from './operands.js'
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
import { columnSql } from './columns.js'
import { analyzeTally } from './tally/analyzeTally.js'

const SEED_LIMIT = 100

/** The read's shape, with its hidden columns: its result keys when it returns rows of its tables, else a tally's
 *  counts, when it is one. */
function instrument(read: ScopedRead): ReadShape {
  const shape = shapeOf(read)
  // Every operand is known once the whole statement is analyzed.
  return { ...shape, operandQuery: read.operands.query() }
}

function shapeOf(read: ScopedRead): ReadShape {
  if (!read.rows) return tallied(read)
  return resultKeys(read, read.rows)
}

/** A read returning rows: hidden columns carry the keys of its rows, and of the rows each depends on. */
function resultKeys(read: ScopedRead, rows: NonNullable<ScopedRead['rows']>): ReadShape {
  const hidden = new HiddenColumns(read)
  const distinct = rows.distinct && distinctOf(read, rows.distinct, hidden)
  const primaryKeys = new Map<Scoped, Instrumented['primaryKey']>()
  for (const alias of read.aliases) {
    // A row of a `SELECT DISTINCT` stands for several: no key tells which.
    if (alias.role === 'top' && !distinct) primaryKeys.set(alias, hidden.primaryKeyOf(alias))
  }
  const instrumented = read.aliases.map((alias) => ({
    alias,
    correlations: alias.correlations.map((c) => hidden.correlation(c)),
    partners: alias.partners.map((c) => hidden.correlation(c)),
    countHidden: hidden.countOf(alias),
    joins: alias.joins.map((join) => ({ partner: join.partner, join: hidden.join(join) })),
  }))
  const joins = instrumented.flatMap((i) => i.joins)
  const aliases = new Map(
    instrumented.map((i) => {
      const seeds: Instrumented['seeds'] = []
      for (const { partner, join } of joins) {
        if (partner === i.alias && join.seed !== undefined) seeds.push({ column: join.partnerColumn, seed: join.seed })
      }
      return [i.alias, aliasOf({ ...i, primaryKey: primaryKeys.get(i.alias) ?? [], seeds })]
    }),
  )
  const sort = rows.sort?.map((key) => {
    const alias = aliases.get(key.alias)
    assert(alias)
    return { ...key, alias, reads: key.reads.map((column) => ({ column, hidden: hidden.of(key.alias, column) })) }
  })
  return {
    aliases: [...aliases.values()],
    alsoReads: read.alsoReads,
    hiddenColumns: hidden.list,
    operands: read.operands.list,
    limit: rows.limit,
    offset: rows.offset,
    sort,
    distinct,
    state: hidden.seedQuery(),
  }
}

/** The distinct columns of a `SELECT DISTINCT`, and how many rows each of its rows stands for. */
function distinctOf(read: ScopedRead, columns: Column[], hidden: HiddenColumns): NonNullable<ReadShape['distinct']> {
  const [alias] = read.aliases
  assert(alias)
  // A function of the distinct columns: it leaves which rows are distinct as it was.
  const partition = columns.map((column) => columnSql(alias, column)).join(', ')
  return {
    columns: columns.map((column) => ({ column, hidden: hidden.of(alias, column) })),
    countHidden: hidden.add(read.catalog.dialect.text(`count(*) OVER (PARTITION BY ${partition})`)),
  }
}

/** An alias with what the hidden columns carry for it. */
type Instrumented = {
  alias: Scoped
  primaryKey: { column: Column; hidden: number }[]
  correlations: Correlation[]
  partners: Correlation[]
  joins: { join: Join }[]
  seeds: { column: Column; seed: number }[]
  countHidden: number | undefined
}

function aliasOf({ alias, primaryKey, correlations, partners, joins, seeds, countHidden }: Instrumented): Alias {
  const of = commonOf(alias)
  const [correlation] = correlations
  switch (alias.role) {
    case 'top':
      return { ...of, role: 'top', primaryKey, partners, joins: joins.map(({ join }) => join), seeds }
    case 'child':
      return { ...of, role: 'child', correlations }
    // An `EXISTS` table has its one correlation, and its subquery (`filterBySubquery()`).
    case 'exists':
      assert(correlation)
      assert(countHidden !== undefined)
      return { ...of, role: 'exists', correlation, countHidden }
    case 'anti':
      assert(correlation)
      return { ...of, role: 'anti', correlation }
    case 'other':
      return { ...of, role: 'other' }
  }
}

/** The hidden columns of a read returning rows, each expression once. */
class HiddenColumns {
  readonly list: HiddenColumn[] = []
  /** Those holding a seed (`Join.seed`). */
  private readonly seeds = new Set<number>()
  private readonly read: ScopedRead

  constructor(read: ScopedRead) {
    this.read = read
  }

  add(expression: string, column?: Column): number {
    const known = this.list.findIndex((hidden) => hidden.expression === expression)
    if (known !== -1) return known
    return this.list.push({ expression, column }) - 1
  }

  /** The `column` of `alias`'s row. */
  of(alias: Scoped, column: Column): number {
    return this.add(this.read.catalog.dialect.text(columnSql(alias, column), column), column)
  }

  /** How many rows an `EXISTS` finds for each outer row. */
  countOf({ countQuery }: Scoped): number | undefined {
    if (countQuery === undefined) return undefined
    return this.add(countQuery)
  }

  primaryKeyOf(alias: Scoped): { column: Column; hidden: number }[] {
    return alias.table.primaryKey.map((name) => {
      const column = columnNamed(alias.table, name)
      return { column, hidden: this.of(alias, column) }
    })
  }

  correlation({ column, parent, parentColumn }: ScopedCorrelation): Correlation {
    return { column, parentColumn, hidden: this.of(parent, parentColumn) }
  }

  join({ column, partner, partnerColumn }: ScopedJoin): Join {
    if (partner.role !== 'top') return { column, partnerColumn, hidden: undefined, seed: undefined }
    const hidden = this.of(partner, partnerColumn)
    const routes = partner.routes.filter((route) => !route.derived)
    if (partner.isView || routes.length === 0) return { column, partnerColumn, hidden, seed: undefined }
    const seed = this.add(seedOf(partner, partnerColumn, routes, this.read))
    this.seeds.add(seed)
    return { column, partnerColumn, hidden, seed }
  }

  /** The query reading the seeds when the result is empty: the same row of hidden columns, with only them. */
  seedQuery(): ReadShape['state'] {
    if (this.seeds.size === 0) return undefined
    const row = this.list.map(({ expression }, i) => {
      if (!this.seeds.has(i)) return 'NULL'
      return expression
    })
    return { ...this.read.catalog.dialect.bindParams(`SELECT ${row.join(', ')}`), onlyWhenEmpty: true }
  }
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
function commonOf({ name, table, columns, nullable, condition, routes, referenced }: Scoped) {
  return { name, table, columns, nullable, condition, routes, referenced }
}

/** The distinct `column` values of `alias`'s rows its `routes` allow, as a JSON array; up to `SEED_LIMIT + 1`. */
function seedOf(alias: Scoped, column: Column, routes: Route[], read: ScopedRead): string {
  const { dialect } = read.catalog
  const name = quote(alias.name)
  const value = dialect.text(`${name}.${quote(column.name)}`, column)
  const allowed = routes.map((route) => routeSql(route, name, read.operands.list))
  const from = `${alias.table.sqlName} AS ${name} WHERE ${allowed.join(' AND ')}`
  const values = `SELECT DISTINCT ${value} AS "v" FROM ${from} LIMIT ${SEED_LIMIT + 1}`
  return `(SELECT ${dialect.jsonAgg('"v"')} FROM (${values}) AS "__live_seed")`
}

/** `route` as a condition on the rows of the table called `name`, a quoted name. */
function routeSql(route: Route, name: string, operands: Operand[]): string {
  const column = `${name}.${quote(route.column.name)}`
  if (route.kind === 'anyOf') return `${column} = ANY(${expressionOf(operands, route.anyOf)})`
  const values = route.values.map((value) => {
    if (value.kind !== 'operand') return 'NULL'
    return expressionOf(operands, value.index)
  })
  return `${column} IN (${values.join(', ')})`
}

function expressionOf(operands: Operand[], index: number): string {
  const operand = operands[index]
  assert(operand)
  return operand.expression
}

/** The column `name` of `table`, one its catalog lists. */
function columnNamed(table: Table, name: string): Column {
  const column = table.column.get(name)
  assert(column)
  return column
}
