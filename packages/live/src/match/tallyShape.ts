export { analyzeTally }
export type { TallyShape, TallyContext, ColumnAggregate, Comparison, SetTree }

import type { Column } from '../core/catalog.js'
import type { Dialect } from '../core/dialect.js'
import { isAggregateCall, names, splitAnd, walk, type Node } from '../core/tree.js'
import { compareAlike, hasCanonicalText } from '../core/types.js'
import { PRECISION_BUDGET } from '../core/vocabulary.js'
import { assert } from '../util/assert.js'
import { COMPARISONS } from './condition.js'
import { sqlOf } from './filters.js'
import { isOperand, type Operands } from './operands.js'
import type { Alias } from './readShape.js'

/** A read decided by how many matching rows have which values: a grouped aggregate with `HAVING`, `min`, `max` or
 *  `count(DISTINCT)`, or a set operation (`UNION`, `INTERSECT`, `EXCEPT`). A query run right after the read counts
 *  the rows; each change then moves the counts, and counts only when they can change what the read returned. */
type TallyShape = {
  /** The one table of an aggregate, or each branch of a set operation. */
  sources: TallySource[]
  rule: GroupRule | SetRule
}

type TallySource = {
  alias: Alias
  /** The columns its rows are counted by: the group's (`groupColumns` of them), then the columns `min`, `max` and
   *  `count(DISTINCT)` read. A set operation's branch has only group columns: its output. */
  columns: Column[]
  groupColumns: number
}

type GroupRule = {
  kind: 'groups'
  /** Without `GROUP BY` there is one group, in the result even without rows. */
  grouped: boolean
  /** The hidden columns holding each result row's group columns. */
  groupHidden: number[]
  /** `min`, `max` and `count(DISTINCT)` in the select list or `ORDER BY`, alone or in an expression, and the hidden column
   *  holding each value. */
  outputs: { aggregate: ColumnAggregate; hidden: number }[]
  /** Another aggregate is in either: a row entering or leaving its group can change it. */
  otherAggregates: boolean
  /** Either uses a column the groups don't share and `outputs` doesn't hold: any change to a row can change its group. */
  otherColumns: boolean
  /** `HAVING`, as comparisons that all hold. */
  having: Comparison[]
}

/** `count(*)`, an aggregate of the source's `columns[column]`, or in `HAVING` the `sum` of an integer column. */
type Aggregate = { kind: 'count' } | ColumnAggregate | { kind: 'sum'; column: number }
type ColumnAggregate = { kind: 'min' | 'max' | 'countDistinct'; column: number }
/** `aggregate operator value`, `value` an operand of the read (`Operands`). */
type Comparison = { aggregate: Aggregate; operator: string; operand: number }

/** The result's rows are the hidden columns: a set operation's output. */
type SetRule = { kind: 'set'; tree: SetTree }

/** A branch, by its source's index, or a set operation of two. */
type SetTree = number | { op: 'union' | 'intersect' | 'except'; left: SetTree; right: SetTree }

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
  /** Counts the matching rows of each source by its columns: `[source, ...texts]` as JSON, and a count. */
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
  return select.op in SET_OPERATIONS ? analyzeSetOperation(select, context) : analyzeGroups(select, context)
}

/** A grouped (or whole-table) aggregate of one table, whose `HAVING` and outputs the counts decide. */
function analyzeGroups(select: Node, context: TallyContext): TallyAnalysis | undefined {
  const alias = context.tableOf(select)
  // Without columns (`SELECT FROM t GROUP BY x`), its hidden ones would have no list to join.
  if (!alias || !select.targetList) return undefined
  if (context.aliases.length !== 1 || distinctOrWindowed(select) || limitedOrWith(select)) return undefined
  const columnOf = (node: Node | undefined) => (node?.ColumnRef ? context.columnOf(select, node) : undefined)
  const columns: Column[] = []
  for (const item of (select.groupClause ?? []) as Node[]) {
    const c = columnOf(item)
    if (!c) return undefined
    columns.push(c)
  }
  const counted: Counted = { columns, groupColumns: columns.length, columnOf }

  const { dialect } = context
  const read = outputsOf(select, { alias, counted, context })
  if (!read) return undefined
  const { hiddenColumns, outputs, otherAggregates, otherColumns } = read
  const having = havingOf(select, counted, context.operands)
  if (!having) return undefined
  // Without `HAVING`, each group is in the result: the counts can't rule out a change to what they don't hold.
  if (having.length === 0 && (otherColumns || outputs.length === 0)) return undefined

  const from = dialect.fromClauseAt(context.text, select.fromClause[0].RangeVar.location)
  if (!from) return undefined
  const { groupColumns } = counted
  const source = { alias, columns, groupColumns }
  const groupHidden = columns.slice(0, groupColumns).map((_, i) => i)
  return {
    shape: {
      sources: [source],
      rule: { kind: 'groups', grouped: groupColumns > 0, groupHidden, outputs, otherAggregates, otherColumns, having },
    },
    hiddenColumns,
    query: countsQuery([source], [from.text], dialect),
  }
}

/** What a grouped read returns besides its groups: the aggregates the counts tell (`outputs`), each in a hidden column
 *  after the groups' columns, and whether it has others, or columns it isn't grouped by. `undefined` with a window
 *  function. */
function outputsOf(
  select: Node,
  { alias, counted, context }: { alias: Alias; counted: Counted; context: TallyContext },
): (Pick<GroupRule, 'outputs' | 'otherAggregates' | 'otherColumns'> & { hiddenColumns: string[] }) | undefined {
  const { dialect } = context
  const { columns, columnOf } = counted
  const hiddenColumns = columns.map((c) => dialect.text(sqlOf(alias, c), c))
  const outputs: GroupRule['outputs'] = []
  let otherAggregates = false
  let otherColumns = false
  let windowed = false
  for (const value of outputValues(select)) {
    walk(value, (key, node) => {
      if (key === 'ColumnRef') {
        const c = columnOf({ ColumnRef: node })
        otherColumns ||= !c || !columns.slice(0, counted.groupColumns).includes(c)
      }
      if (key !== 'FuncCall') return true
      const aggregate = aggregateOf({ FuncCall: node }, counted)
      if (aggregate && aggregate.kind !== 'count') {
        const c = sqlOf(alias, columnAt(columns, aggregate.column))
        const call = aggregate.kind === 'countDistinct' ? `count(DISTINCT ${c})` : `${aggregate.kind}(${c})`
        outputs.push({ aggregate, hidden: hiddenColumns.push(dialect.text(call)) - 1 })
        return false
      }
      windowed ||= Boolean(node.over)
      otherAggregates ||= isAggregateCall(node, context.aggregates)
      return true
    })
  }
  return windowed ? undefined : { hiddenColumns, outputs, otherAggregates, otherColumns }
}

/** The values of `select`'s list, and those its `ORDER BY` adds: a name it shares with the list is that value. */
function outputValues(select: Node): Node[] {
  const targets = (select.targetList as Node[]).map((target) => target.ResTarget)
  const sorts = ((select.sortClause ?? []) as Node[]).map((sort) => sort.SortBy.node as Node)
  const added = sorts.filter((node) => !targets.some((target) => target.name && target.name === onlyName(node)))
  return [...targets.map((target) => target.val as Node), ...added]
}

/** The columns a grouped read's rows are counted by: its `GROUP BY` columns (`groupColumns` of them), then each column
 *  an aggregate reads, added as found; `columnOf`, the column a node names. */
type Counted = { columns: Column[]; groupColumns: number; columnOf: (node: Node | undefined) => Column | undefined }

/** `count(*)`, or a `min`, `max` or `count(DISTINCT)` of a column, which joins the counted columns. */
function aggregateOf(node: Node, counted: Counted): { kind: 'count' } | ColumnAggregate | undefined {
  const call = node.FuncCall
  if (!call || !isPlainCall(call)) return undefined
  const name = names(call.funcname).at(-1)
  if (name === 'count' && call.agg_star) return { kind: 'count' }
  const c = onlyColumnOf(call, counted)
  if (!c) return undefined
  if (name === 'min' || name === 'max') return { kind: name, column: countedIndex(c, counted) }
  if (name === 'count' && call.agg_distinct) return { kind: 'countDistinct', column: countedIndex(c, counted) }
  return undefined
}

/** A `sum` of an integer column, which joins the counted columns. */
function sumOf(node: Node, counted: Counted): Aggregate | undefined {
  const call = node.FuncCall
  if (!call || !isPlainCall(call) || call.agg_distinct || call.agg_star) return undefined
  const c = onlyColumnOf(call, counted)
  if (names(call.funcname).at(-1) !== 'sum' || !c || !INTEGERS.has(c.base.join('.'))) return undefined
  return { kind: 'sum', column: countedIndex(c, counted) }
}

/** A call neither windowed, filtered nor ordered. */
function isPlainCall(call: Node): boolean {
  return !call.over && !call.agg_filter && !call.agg_order
}

/** The column a call's one argument names. */
function onlyColumnOf(call: Node, counted: Counted): Column | undefined {
  const [arg, ...more] = (call.args ?? []) as Node[]
  return more.length === 0 ? counted.columnOf(arg) : undefined
}

/** The index of `c` among the counted columns after the group's, added when it isn't one yet. */
function countedIndex(c: Column, { columns, groupColumns }: Counted): number {
  const known = columns.indexOf(c, groupColumns)
  return known !== -1 ? known : columns.push(c) - 1
}

/** The name `node` is, when it's an unqualified one. */
function onlyName(node: Node): string | undefined {
  const [name, ...more] = names(node.ColumnRef?.fields ?? [])
  return more.length === 0 ? name : undefined
}

/** `HAVING` as comparisons of aggregates with operands; `undefined` when one isn't. */
function havingOf(select: Node, counted: Counted, operands: Operands): Comparison[] | undefined {
  const having: Comparison[] = []
  for (const conjunct of splitAnd(select.havingClause)) {
    const expr = conjunct.A_Expr
    const operator = expr?.kind === 'AEXPR_OP' ? names(expr.name)[0] : undefined
    const aggregate = expr && (aggregateOf(expr.lexpr, counted) ?? sumOf(expr.lexpr, counted))
    if (!aggregate || operator === undefined || !COMPARISONS.has(operator) || !isOperand(expr.rexpr)) return undefined
    const as = typeOf(aggregate, counted.columns)
    const operand = operands.of(expr.rexpr, { as, form: 'computed' })
    if (operand === undefined) return undefined
    having.push({ aggregate, operator, operand })
  }
  return having
}

/** The type an untyped operand compared with `aggregate` is read as, the aggregate's: `count` is a `bigint`, `min` and
 *  `max` the column's, and `sum` a `bigint`, or a `numeric` of `bigint`s. */
function typeOf(aggregate: Aggregate, columns: Column[]): Pick<Column, 'sqlType' | 'base' | 'category'> {
  if (aggregate.kind === 'count' || aggregate.kind === 'countDistinct') return COUNT
  const column = columnAt(columns, aggregate.column)
  if (aggregate.kind !== 'sum') return column
  return column.base[1] === 'int8' ? NUMERIC : COUNT
}

/** Whether `select` has a `LIMIT`, an `OFFSET` or a `WITH`, which the counts don't follow. */
function limitedOrWith(select: Node): boolean {
  return Boolean(select.limitCount || select.limitOffset || select.withClause)
}

function distinctOrWindowed(select: Node): boolean {
  return Boolean(select.distinctClause || select.windowClause)
}

/** A branch of a set operation: its source, its `FROM` clause and the hidden columns inserted before it. */
type SetBranch = { source: TallySource; from: { start: number; text: string }; hidden: string[] }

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
  if (sources.some((s) => s.columns.some((c, i) => !compareAlike(c, columnAt(columns, i))))) return undefined
  return {
    shape: { sources, rule: { kind: 'set', tree } },
    hiddenColumns: first.hidden,
    hiddenAt: branches.map(({ from, hidden }) => ({ from: from.start, columns: hidden })),
    query: countsQuery(
      sources,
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
  return op && !node.all && left !== undefined && right !== undefined ? { op, left, right } : undefined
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
    const c = value.ColumnRef ? context.columnOf(select, value) : undefined
    // The hidden columns are part of each output row: rows the database calls equal must stay equal.
    if (!c || !hasCanonicalText(c)) return undefined
    columns.push(c)
  }
  const from = context.dialect.fromClauseAt(context.text, select.fromClause[0].RangeVar.location)
  if (!from) return undefined
  const hidden = columns.map((c) => context.dialect.text(sqlOf(alias, c), c))
  return { source: { alias, columns, groupColumns: columns.length }, from, hidden }
}

function countsQuery(sources: TallySource[], fromClauses: string[], dialect: Dialect): string {
  const counts = sources.map((source, i) => {
    const texts = source.columns.map((c) => dialect.text(sqlOf(source.alias, c), c))
    return `SELECT ${dialect.jsonArray([`'${i}'`, ...texts])}, ${dialect.text('count(*)')} ${fromClauses[i]} GROUP BY 1`
  })
  return `${counts.join(' UNION ALL ')} LIMIT ${PRECISION_BUDGET + 1}`
}

/** The column at `index` of `columns`, one they have. */
function columnAt(columns: Column[], index: number): Column {
  const column = columns[index]
  assert(column)
  return column
}
