export { joinConditions }

// The conditions a join pairs its sides' rows by.

import { comparison, namesOf, splitAnd, type Node, type RangeVar } from '../core/tree.js'
import { cteNamed, mayList, referencesAll } from './columns.js'
import type { Analysis, Scope, Scoped } from './readShape.js'

/** `known`: the columns of each item of both sides are. */
type Context = { known: boolean; scope: Scope; analysis: Analysis }

/** The conjuncts of a join's `ON`, and the equalities of its `USING` or `NATURAL`: `undefined` for one that can't be
 *  told. */
function joinConditions(join: Node, left: Scoped[], right: Scoped[], context: Context): (Node | undefined)[] {
  const columns = joinedColumns(join, left, right, context)
  // Also those of a side joined to one whose columns aren't known here.
  for (const { columns: listed, referenced } of [...left, ...right])
    for (const name of columns) if (listed.has(name)) referenced.add(listed.get(name)?.name ?? name)
  if (join.isNatural && !context.known) return [undefined]
  return [...splitAnd(join.quals), ...columns.map((column) => usingEquality(column, join, context))]
}

/** The columns a join's `USING` names, or those both sides of a `NATURAL` join have. A side whose columns aren't all
 *  `known` may have any column in common with the other: every column of both sides counts as used. */
function joinedColumns(join: Node, left: Scoped[], right: Scoped[], { known }: Context): string[] {
  if (!join.isNatural) return namesOf(join.usingClause)
  if (known) return commonColumns(left, right)
  for (const alias of [...left, ...right]) referencesAll(alias)
  return []
}

/** The names of the columns both sides of a `NATURAL` join have. */
function commonColumns(left: Scoped[], right: Scoped[]): string[] {
  const has = (side: Scoped[], name: string) => side.some((alias) => alias.columns.has(name))
  return left.flatMap((alias) => [...alias.columns.keys()]).filter((name) => has(right, name))
}

function usingEquality(column: string, join: Node, context: Context): Node | undefined {
  const left = sourcesOf(column, join.larg, true, context)
  const right = sourcesOf(column, join.rarg, true, context)
  if (!left?.length || !right?.length) return undefined
  return comparison('AEXPR_OP', '=', firstNotNull(left), firstNotNull(right))
}

function firstNotNull(columns: Node[]): Node | undefined {
  if (columns.length === 1) return columns[0]
  return { CoalesceExpr: { args: columns } }
}

/** The columns a `USING` reads as `column` of `item`, a side of its join: the first that isn't `NULL` counts. None when
 *  it has no such column, `undefined` when that can't be told. `paired`: a `USING` names it, so the item has it. */
function sourcesOf(column: string, item: Node, paired: boolean, context: Context): Node[] | undefined {
  const join = item.JoinExpr
  if (!join || join.alias) return columnOfItem(column, item, paired, context)
  const pairs = namesOf(join.usingClause).includes(column)
  const left = sourcesOf(column, join.larg, pairs, context)
  const right = sourcesOf(column, join.rarg, pairs, context)
  if (pairs || join.isNatural) {
    // Each row of a `RIGHT JOIN` has the right side's, and one of a `FULL JOIN` either's.
    if (join.jointype === 'JOIN_RIGHT') return firstWithColumn(right, left)
    if (join.jointype === 'JOIN_FULL') return left && right && [...left, ...right]
  } else if (!left && right?.length && !context.analysis.catalog.dialect.usingTakesFirst) return right
  return firstWithColumn(left, right)
}

function firstWithColumn(first: Node[] | undefined, second: Node[] | undefined): Node[] | undefined {
  if (first?.length === 0) return second
  return first
}

function columnOfItem(column: string, item: Node, paired: boolean, context: Context): Node[] | undefined {
  const { scope, analysis } = context
  if (item.RangeTableSample) return columnOfItem(column, item.RangeTableSample.relation, paired, context)
  const [range] = Object.values(item)
  const name = range.alias?.aliasname ?? range.relname
  const alias = scope.aliases.get(name)
  if (alias && !alias.columns.has(column)) return []
  if (name && (alias || paired))
    return [{ ColumnRef: { fields: [name, column].map((sval) => ({ String: { sval } })) } }]
  const select = selectOf(item, scope)
  if (select && !mayList(select, column, analysis.scopes.get(select))) return []
  return undefined
}

/** The query whose select list names the columns of `item`, a subquery or a `WITH` query. */
function selectOf({ RangeVar: rv, RangeSubselect: sub }: Node, scope: Scope): Node | undefined {
  const { alias } = (rv ?? sub ?? {}) as Pick<RangeVar, 'alias'>
  if (alias?.colnames) return undefined
  if (rv && !rv.schemaname) return cteNamed(rv.relname, scope)?.select
  return sub?.subquery.SelectStmt
}
