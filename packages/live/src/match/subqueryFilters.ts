export { filterBySubquery, filtersOuter, filteringSublink, outerReferences }

// `EXISTS`, `IN` and their opposites in the outer `WHERE`: a table of its own filters the rows of the result.

import { isRowsRead, type Catalog } from '../core/catalog.js'
import { namesOf, quote, walk, type Node } from '../core/tree.js'
import { compareAlike } from '../core/types.js'
import { assert } from '../util/assert.js'
import { columnOf, columnSql, resolveColumn } from './columns.js'
import { allOf, inListCondition } from './condition.js'
import { deriveRoutes } from './filters.js'
import type { Analysis, Edge, Scope, Scoped } from './readShape.js'
import { TRUE } from './truth.js'

/** The one table of a subquery, whose scope is `scope`. */
type Child = { alias: Scoped; scope: Scope }

/** The subquery a conjunct tests, when it's an `EXISTS` or an `IN` (`= ANY`), or the opposite of one (`negated`). */
function filteringSublink(conjunct: Node): { sublink: Node; negated: boolean } | undefined {
  const negated = conjunct.BoolExpr?.boolop === 'NOT_EXPR'
  let tested = conjunct
  if (negated) tested = conjunct.BoolExpr.args[0]
  const sublink = tested.SubLink
  const operator = namesOf(sublink?.operName)
  const isIn = sublink?.subLinkType === 'ANY_SUBLINK' && (operator.length === 0 || operator.join() === '=')
  if (!isIn && sublink?.subLinkType !== 'EXISTS_SUBLINK') return undefined
  return { sublink, negated }
}

/** `EXISTS (SELECT … FROM child WHERE child.x = outer.y AND …)` or `outer.y IN (SELECT child.x FROM child WHERE …)`: an
 *  outer row is in the result while the subquery finds rows for it, or for the opposite (`negated`) while it finds none.
 *  Needs one child table, tied to the outer rows by one equality only, each of its rows one row of the subquery, whose
 *  own scope is `sub`. */
function filterBySubquery(
  { sublink, negated }: { sublink: Node; negated: boolean },
  sub: Scope | undefined,
  scope: Scope,
  { text, catalog }: Analysis,
): void {
  const subquery = sublink.subselect.SelectStmt
  const child = oneTableOf(subquery, sub, catalog)
  if (!child) return
  const isExists = sublink.subLinkType === 'EXISTS_SUBLINK'
  const edge = edgeOf(sublink, child, scope)
  if (!edge) return
  if (negated) {
    // `NOT IN` of a list holding a `NULL`, or of one, isn't true, where `NOT EXISTS` is.
    if (isExists || (edge.column.notNull && edge.otherColumn.notNull)) filtersOuter(edge, 'anti', scope)
  } else {
    const found = text && catalog.dialect.parenthesizedAt(text, sublink.location)
    if (!found || !filtersOuter(edge, 'exists', scope)) return
    const { alias, column, other, otherColumn } = edge
    let where = ''
    if (!isExists) {
      // The subquery's column is named as Postgres and SQLite name a column reference's.
      const name = quote(subquery.targetList[0].ResTarget.name ?? column.name)
      where = ` WHERE ${columnSql(other, otherColumn)} = "__live_e".${name}`
    }
    alias.countQuery = `(SELECT CAST(count(*) AS TEXT) FROM ${found} AS "__live_e"${where})`
    other.joins.push({ column: otherColumn, partner: alias, partnerColumn: column })
  }
  // The `NULL` of a left join's row without a match passes an empty list only: any listed row refuses it.
  if (isExists || (negated && edge.other.nullable)) return
  if (negated && !edge.column.notNull) keepListed(edge)
  else deriveRoutes([edge])
}

/** Of the rows a `NOT IN` lists, keeps those with a value the outer rows may have, or a `NULL`: it refuses them all. */
function keepListed({ alias, column, other, otherColumn }: Edge): void {
  for (const route of other.routes) {
    if (route.kind !== 'values' || route.column !== otherColumn) continue
    const isListed = inListCondition(column, route.values)
    alias.condition = allOf([
      alias.condition,
      (row, operands) => {
        if (row[column.name] === null) return TRUE
        return isListed(row, operands)
      },
    ])
  }
}

/** The equality tying a subquery's table to an outer row; `undefined` when more does. */
function edgeOf(sublink: Node, child: Child, scope: Scope): Edge | undefined {
  if (sublink.subLinkType === 'EXISTS_SUBLINK') return existsEdge(sublink.subselect.SelectStmt, child)
  return inEdge(sublink, child, scope)
}

/** The equality tying an `EXISTS`'s table to an outer row, its one reference of one. */
function existsEdge(subquery: Node, child: Child): Edge | undefined {
  const [edge, ...others] = child.scope.edges.filter((e) => e.alias === child.alias && e.other !== child.alias)
  if (others.length > 0 || outerReferences(subquery.whereClause, child.scope) !== 1) return undefined
  return edge
}

/** `outer.y = child.x`, for a subquery listing `child.x` that references no outer row. */
function inEdge(sublink: Node, child: Child, scope: Scope): Edge | undefined {
  const subquery = sublink.subselect.SelectStmt
  // Each listed value is one row of the table: no `DISTINCT` or `LIMIT` picks among them.
  if (subquery.distinctClause || subquery.limitCount || subquery.limitOffset) return undefined
  const [target, ...more] = subquery.targetList as Node[]
  assert(target)
  const { val } = target.ResTarget
  const { testexpr } = sublink
  if (more.length > 0 || !val.ColumnRef || !testexpr.ColumnRef) return undefined
  const listed = columnOf(child.alias, val, child.scope)
  const outer = resolveColumn(testexpr, scope)
  if (!listed || !outer || !compareAlike(outer.column, listed)) return undefined
  if (outerReferences(subquery, child.scope) !== 0) return undefined
  return { alias: child.alias, column: listed, other: outer.alias, otherColumn: outer.column }
}

/** The one table of a subquery, from a plain `FROM` of it: each of its rows is one row of the subquery. */
function oneTableOf(subquery: Node, scope: Scope | undefined, catalog: Catalog): Child | undefined {
  if (scope?.aliases.size !== 1 || scope.opaque.size > 0 || subquery.withClause) return undefined
  if (!isRowsRead(subquery, catalog)) return undefined
  // A sample (`TABLESAMPLE`) may keep other rows when the count runs it again.
  if (!subquery.fromClause[0].RangeVar) return undefined
  const [alias] = scope.aliases.values()
  assert(alias)
  return { alias, scope }
}

/** The subquery's table `edge.alias` filters the outer rows of `edge.other` as `role` says, when they are rows of the
 *  read's result. */
function filtersOuter(edge: Edge, role: 'exists' | 'anti', scope: Scope): boolean {
  const { alias: child, column, other, otherColumn } = edge
  if (scope.aliases.get(other.name) !== other || other.role !== 'top' || other.nullable) return false
  child.role = role
  child.correlations.push({ column, parent: other, parentColumn: otherColumn })
  return true
}

/** How many column references in `node` don't belong to `own`, tables of `scope`; `Infinity` when one can't be told. */
function outerReferences(node: unknown, scope: Scope, own = [...scope.aliases.values()]): number {
  let count = 0
  walk(node, (key, value) => {
    if (key === 'SubLink') count = Infinity
    if (key !== 'ColumnRef') return
    const found = resolveColumn({ ColumnRef: value }, scope)
    if (!found) count = Infinity
    else if (!own.includes(found.alias)) count++
  })
  return count
}
