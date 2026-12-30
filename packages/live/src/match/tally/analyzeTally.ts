export { analyzeTally }

import type { Column } from '../../core/catalog.js'
import type { Dialect } from '../../core/dialect.js'
import { isAggregateCall, namesOf, splitAnd, walk, type Node } from '../../core/tree.js'
import { compareAlike, extremeType, hasCanonicalText } from '../../core/types.js'
import { columnSql } from '../columns.js'
import { COMPARISONS } from '../condition.js'
import type { Operands } from '../operands.js'
import type { Alias } from '../readShape.js'
import { countsQuery } from './countsQuery.js'
import type { GroupsShape, Measure, SetSource, SetTree, TallyShape, Test } from './shape.js'

/** What the analysis of the whole statement tells. */
type TallyContext = {
  text: string
  dialect: Dialect
  /** `Catalog.aggregates`. */
  aggregates: ReadonlySet<string>
  /** Every table occurrence in the statement. */
  aliases: Alias[]
  /** The one table a plain `SELECT` reads, without subqueries or functions in its `FROM`. */
  tableOf: (select: Node) => Alias | undefined
  /** The column of that table `ref` names. */
  columnOf: (select: Node, ref: Node) => Column | undefined
  operands: Operands
}

type TallyAnalysis = {
  shape: TallyShape
  hiddenColumns: string[]
  hiddenAt?: { from: number; columns: string[] }[]
  /** `countsQuery()` */
  query: string
}

/** The type of `count`, and of the `sum` of smaller integers: an operand compared with it is read as a `bigint`. */
const COUNT = { sqlType: 'pg_catalog.int8', base: ['pg_catalog', 'int8'], category: 'N' } as const
/** The type of the `sum` of `bigint`s. */
const NUMERIC = { sqlType: 'pg_catalog.numeric', base: ['pg_catalog', 'numeric'], category: 'N' } as const

/** The integer columns, whose `sum` the counts bound exactly. */
const INTEGERS = new Set(['pg_catalog.int2', 'pg_catalog.int4', 'pg_catalog.int8', 'main.integer'])

const SET_OPERATIONS: Record<string, 'union' | 'intersect' | 'except'> = {
  SETOP_UNION: 'union',
  SETOP_INTERSECT: 'intersect',
  SETOP_EXCEPT: 'except',
}

function analyzeTally(select: Node, context: TallyContext): TallyAnalysis | undefined {
  if (select.op in SET_OPERATIONS) return analyzeSetOperation(select, context)
  return analyzeGroups(select, context)
}

/** A grouped (or whole-table) aggregate of one table, whose `HAVING` and outputs the counts decide. */
function analyzeGroups(select: Node, context: TallyContext): TallyAnalysis | undefined {
  const alias = context.tableOf(select)
  // Without columns (`SELECT FROM t GROUP BY x`), its hidden ones would have no list to join.
  if (!alias || !select.targetList) return undefined
  if (context.aliases.length !== 1 || distinctOrWindowed(select) || limitedOrWith(select)) return undefined
  const columnOf = (node: Node | undefined) => columnNamed(node, select, context)
  const groupBy: Column[] = []
  for (const item of (select.groupClause ?? []) as Node[]) {
    const c = columnOf(item)
    if (!c) return undefined
    groupBy.push(c)
  }
  const read: GroupedRead = { alias, groupBy, columnOf, measures: [] }
  const returned = outputsOf(select, read, context)
  if (!returned) return undefined
  const { hiddenColumns, outputs, otherAggregates, otherColumns } = returned
  const having = havingOf(select, read, context.operands)
  if (!having) return undefined
  // Without `HAVING`, each group is in the result: the counts can't rule out a change to what they don't hold.
  if (having.length === 0 && (otherColumns || outputs.length === 0)) return undefined

  const from = context.dialect.fromClauseAt(context.text, select.fromClause[0].RangeVar.location)
  if (!from) return undefined
  const shape: GroupsShape = {
    kind: 'groups',
    alias,
    groupBy,
    countsRows: groupBy.length > 0 || having.some(({ measure }) => measure === 'rows'),
    measures: read.measures,
    outputs,
    otherAggregates,
    otherColumns,
    having,
  }
  return { shape, hiddenColumns, query: countsQuery(shape, [from.text], context.dialect) }
}

/** The column of `select`'s table `node` is; `undefined` when it's anything else. */
function columnNamed(node: Node | undefined, select: Node, context: TallyContext): Column | undefined {
  if (!node?.ColumnRef) return undefined
  return context.columnOf(select, node)
}

/** A grouped read as it's analyzed; `columnOf`: the column a node names. What its aggregates read joins `measures`. */
type GroupedRead = {
  alias: Alias
  groupBy: Column[]
  measures: Measure[]
  columnOf: (node: Node | undefined) => Column | undefined
}

/** What a grouped read returns or sorts by besides its groups; `undefined` with a window function. */
function outputsOf(
  select: Node,
  read: GroupedRead,
  { dialect, aggregates }: TallyContext,
): (Pick<GroupsShape, 'outputs' | 'otherAggregates' | 'otherColumns'> & { hiddenColumns: string[] }) | undefined {
  const { alias, groupBy, columnOf, measures } = read
  const hiddenColumns = groupBy.map((c) => dialect.text(columnSql(alias, c), c))
  const outputs: GroupsShape['outputs'] = []
  let otherAggregates = false
  let otherColumns = false
  let windowed = false
  for (const value of outputValues(select)) {
    walk(value, (key, node) => {
      if (key === 'ColumnRef') {
        const c = columnOf({ ColumnRef: node })
        otherColumns ||= !c || !groupBy.includes(c)
      }
      if (key !== 'FuncCall') return true
      const aggregate = aggregateOf({ FuncCall: node }, read)
      if (aggregate && aggregate.kind !== 'rows' && aggregate.kind !== 'sum') {
        const { kind, column } = aggregate
        const hidden = hiddenColumns.push(dialect.text(aggregateSql(kind, columnSql(alias, column)))) - 1
        outputs.push({ measure: indexIn(measures, { kind, column }), hidden })
        return false
      }
      windowed ||= Boolean(node.over)
      otherAggregates ||= isAggregateCall(node, aggregates)
      return true
    })
  }
  if (windowed) return undefined
  return { hiddenColumns, outputs, otherAggregates, otherColumns }
}

function aggregateSql(kind: 'min' | 'max' | 'distinct', column: string): string {
  if (kind === 'distinct') return `count(DISTINCT ${column})`
  return `${kind}(${column})`
}

/** The values of `select`'s list, and those its `ORDER BY` adds: a name it shares with the list is that value. */
function outputValues(select: Node): Node[] {
  const targets = (select.targetList as Node[]).map((target) => target.ResTarget)
  const sorts = ((select.sortClause ?? []) as Node[]).map((sort) => sort.SortBy.node as Node)
  const added = sorts.filter((node) => !targets.some((target) => target.name && target.name === onlyName(node)))
  return [...targets.map((target) => target.val as Node), ...added]
}

/** An aggregate of a column the counts tell; `sum`: of integers, in `HAVING`. */
type ColumnAggregate = { kind: 'min' | 'max' | 'distinct' | 'sum'; column: Column }
/** `rows`: `count(*)`. */
type Aggregate = { kind: 'rows' } | ColumnAggregate

function aggregateOf({ FuncCall: call }: Node, { columnOf }: GroupedRead): Aggregate | undefined {
  // Neither windowed, filtered nor ordered.
  if (!call || call.over || call.agg_filter || call.agg_order) return undefined
  const name = namesOf(call.funcname).at(-1)
  if (name === 'count' && call.agg_star) return { kind: 'rows' }
  const [arg, ...more] = (call.args ?? []) as Node[]
  if (more.length > 0) return undefined
  const column = columnOf(arg)
  if (!column) return undefined
  if (name === 'min' || name === 'max') return { kind: name, column }
  if (name === 'count' && call.agg_distinct) return { kind: 'distinct', column }
  if (name === 'sum' && !call.agg_distinct && INTEGERS.has(column.base.join('.'))) return { kind: 'sum', column }
  return undefined
}

/** The index of `aggregate` in `measures`, added when it isn't in them yet. */
function indexIn(measures: Measure[], aggregate: ColumnAggregate): number {
  const known = measures.findIndex(({ kind, column }) => kind === aggregate.kind && column === aggregate.column)
  if (known !== -1) return known
  return measures.push(aggregate) - 1
}

/** The name `node` is, when it's an unqualified one. */
function onlyName(node: Node): string | undefined {
  const [name, ...more] = namesOf(node.ColumnRef?.fields ?? [])
  if (more.length > 0) return undefined
  return name
}

/** `HAVING` as comparisons of aggregates with operands; `undefined` when one isn't. */
function havingOf(select: Node, read: GroupedRead, operands: Operands): Test[] | undefined {
  const having: Test[] = []
  for (const conjunct of splitAnd(select.havingClause)) {
    const expr = conjunct.A_Expr
    if (expr?.kind !== 'AEXPR_OP') return undefined
    const [operator] = namesOf(expr.name)
    const aggregate = aggregateOf(expr.lexpr, read)
    if (!aggregate || operator === undefined || !COMPARISONS.has(operator) || !operands.isOperand(expr.rexpr))
      return undefined
    const operand = operands.of(expr.rexpr, { as: typeOf(aggregate), form: 'computed' })
    if (operand === undefined) return undefined
    having.push({ measure: measureOf(aggregate, operand, read.measures), operator, operand })
  }
  return having
}

/** What `aggregate`, compared with `operand`, is told by. */
function measureOf(aggregate: Aggregate, operand: number, measures: Measure[]): Test['measure'] {
  if (aggregate.kind === 'rows') return 'rows'
  // Its value compares otherwise than the column's: how each of these does tells nothing.
  if (extremeType(aggregate.column) !== aggregate.column) return indexIn(measures, aggregate)
  switch (aggregate.kind) {
    case 'min':
      return measures.push({ kind: 'comparedMin', column: aggregate.column, operand }) - 1
    case 'max':
      return measures.push({ kind: 'comparedMax', column: aggregate.column, operand }) - 1
    case 'distinct':
    case 'sum':
      return indexIn(measures, aggregate)
  }
}

/** The type of `aggregate`, which an untyped operand compared with it is read as. */
function typeOf(aggregate: Aggregate): Pick<Column, 'sqlType' | 'base' | 'category'> {
  switch (aggregate.kind) {
    case 'rows':
    case 'distinct':
      return COUNT
    case 'min':
    case 'max':
      return aggregate.column
    case 'sum':
      if (aggregate.column.base[1] === 'int8') return NUMERIC
      return COUNT
  }
}

/** Whether `select` has a `LIMIT`, an `OFFSET` or a `WITH`, which the counts don't follow. */
function limitedOrWith(select: Node): boolean {
  return Boolean(select.limitCount || select.limitOffset || select.withClause)
}

function distinctOrWindowed(select: Node): boolean {
  return Boolean(select.distinctClause || select.windowClause)
}

/** A branch of a set operation: its source, its `FROM` clause and the hidden columns inserted before it. */
type SetBranch = { source: SetSource; from: { start: number; text: string }; hidden: string[] }

/** `UNION`, `INTERSECT` and `EXCEPT` (without `ALL`) of plain `SELECT`s of one table's columns. */
function analyzeSetOperation(select: Node, context: TallyContext): TallyAnalysis | undefined {
  if (limitedOrWith(select)) return undefined
  const branches: SetBranch[] = []
  const tree = setTreeOf(select, context, branches)
  const sources = branches.map((branch) => branch.source)
  // A subquery in a branch reads tables the counts don't follow.
  const [first] = branches
  if (tree === undefined || !first || context.aliases.length !== sources.length) return undefined
  // A `date` and a `timestamp` of one instant are one row, but their texts differ.
  const { columns } = first.source
  const isLike = (other: Column, i: number) => columns[i] !== undefined && compareAlike(other, columns[i])
  if (!sources.every((source) => source.columns.every(isLike))) return undefined
  const shape: TallyShape = { kind: 'set', sources, tree }
  return {
    shape,
    hiddenColumns: first.hidden,
    hiddenAt: branches.map(({ from, hidden }) => ({ from: from.start, columns: hidden })),
    query: countsQuery(
      shape,
      branches.map((branch) => branch.from.text),
      context.dialect,
    ),
  }
}

/** `node` as a tree of its branches, each added to `branches`; `undefined` when the counts can't decide it. */
function setTreeOf(node: Node, context: TallyContext, branches: SetBranch[]): SetTree | undefined {
  if (limitedOrWith(node)) return undefined
  if (node.op === 'SETOP_NONE') {
    const branch = setBranchOf(node, context)
    return branch && branches.push(branch) - 1
  }
  // spellcheck-ignore: `larg` and `rarg` are the parse tree's names
  const [left, right] = [setTreeOf(node.larg, context, branches), setTreeOf(node.rarg, context, branches)]
  const op = SET_OPERATIONS[node.op]
  if (!op || node.all || left === undefined || right === undefined) return undefined
  return { op, left, right }
}

/** A plain `SELECT` of one table's columns, as a branch of a set operation. */
function setBranchOf(select: Node, context: TallyContext): SetBranch | undefined {
  const alias = context.tableOf(select)
  // Without columns, its hidden ones would have no list to join.
  if (!alias || !select.targetList) return undefined
  if (select.groupClause || select.havingClause || distinctOrWindowed(select)) return undefined
  const columns: Column[] = []
  for (const target of select.targetList as Node[]) {
    const value = target.ResTarget.val
    const c = columnNamed(value, select, context)
    // The hidden columns are part of each output row: rows the database calls equal must stay equal.
    if (!c || !hasCanonicalText(c)) return undefined
    columns.push(c)
  }
  const from = context.dialect.fromClauseAt(context.text, select.fromClause[0].RangeVar.location)
  if (!from) return undefined
  const hidden = columns.map((c) => context.dialect.text(columnSql(alias, c), c))
  return { source: { alias, columns }, from, hidden }
}
