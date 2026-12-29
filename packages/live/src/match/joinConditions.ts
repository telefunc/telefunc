export { joinConditions }

// The conditions a join pairs its sides' rows by.

import { comparison, namesOf, splitAnd, type Node } from '../core/tree.js'
import { cteNamed, mayList } from './columns.js'
import type { Analysis, Scope, Scoped } from './readShape.js'

/** A side of a join: the names it adds to the scope, and its tables. */
type Side = { names: string[]; aliases: Scoped[] }

/** `known`: whether the columns of every item of both sides are. */
type Context = { known: boolean; scope: Scope; analysis: Analysis }

/** The conjuncts of a join's `ON`, and the equalities of its `USING` or `NATURAL`. */
function joinConditions(join: Node, left: Side, right: Side, context: Context): Node[] {
  const names = [...left.names, ...right.names]
  // Either side may have any column in common with the other.
  if (join.isNatural && !context.known) return [unknownConditionOn(names, { A_Star: {} })]
  let columns = namesOf(join.usingClause)
  if (join.isNatural) columns = commonColumns(left.aliases, right.aliases)
  return [...splitAnd(join.quals), ...columns.map((column) => usingEquality(column, join, names, context))]
}

/** The names of the columns both sides of a `NATURAL` join have. */
function commonColumns(left: Scoped[], right: Scoped[]): string[] {
  const has = (side: Scoped[], name: string) => side.some((alias) => alias.columns.has(name))
  return left.flatMap((alias) => [...alias.columns.keys()]).filter((name) => has(right, name))
}

/** `names`: the items of the join. */
function usingEquality(column: string, join: Node, names: string[], context: Context): Node {
  const left = sourcesOf(column, join.larg, true, context)
  const right = sourcesOf(column, join.rarg, true, context)
  if (left?.length && right?.length) return comparison('AEXPR_OP', '=', firstNotNull(left), firstNotNull(right))
  const mayHave = (name: string) => context.scope.aliases.get(name)?.columns.has(column) ?? true
  return unknownConditionOn(names.filter(mayHave), nameNode(column))
}

/** A condition on `column` of the items `names`, whose outcome can't be told from their rows. */
function unknownConditionOn(names: string[], column: Node): Node {
  return { RowExpr: { args: names.map((name) => columnRef(name, column)) } }
}

function columnRef(item: string, column: Node): Node {
  return { ColumnRef: { fields: [nameNode(item), column] } }
}

function nameNode(sval: string): Node {
  return { String: { sval } }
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
  if (name && (alias || paired)) return [columnRef(name, nameNode(column))]
  const select = selectOf(item, scope)
  if (select && !mayList(select, column, analysis.scopes.get(select))) return []
  return undefined
}

/** The query whose select list names the columns of `item`, a subquery or a `WITH` query. */
function selectOf({ RangeVar: rv, RangeSubselect: sub }: Node, scope: Scope): Node | undefined {
  if ((rv ?? sub)?.alias?.colnames) return undefined
  if (rv && !rv.schemaname) return cteNamed(rv.relname, scope)?.select
  return sub?.subquery.SelectStmt
}
