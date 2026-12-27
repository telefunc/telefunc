export { analyzeSelect }

import { readsOfCalls } from '../core/catalog.js'
import { namesOf, splitAnd, walk, type Node } from '../core/tree.js'
import { assert } from '../util/assert.js'
import { addAlsoReads, readsEverything, readsTable } from './alsoReads.js'
import { markReferenced, referencesAll } from './columns.js'
import { applyFilters, type Filter } from './filters.js'
import { addFromItem, filtersOneTable, type Flags, type FromItems, type SelectFlags } from './fromItems.js'
import { asInnerJoins, pageOrder, unpairFilteredSides } from './outerJoins.js'
import type { Analysis, Edge, Scope, Scoped } from './readShape.js'
import { filterBySubquery, filteringSublink } from './subqueryFilters.js'

/** Returns the scope of a plain `SELECT … FROM`, `undefined` for a set operation or `VALUES`. */
function analyzeSelect(
  stmt: Node,
  parent: Scope | undefined,
  analysis: Analysis,
  flags: SelectFlags,
): Scope | undefined {
  const { outputOnly } = flags
  const scope = scopeIn(analyzeCtes(stmt, parent, analysis, { outputOnly }), { outputOnly })
  if (flags.ofView) scope.inView = true
  if (stmt.op && stmt.op !== 'SETOP_NONE') {
    // spellcheck-ignore: `larg` and `rarg` are the parse tree's names
    analyzeSelect(stmt.larg, scope, analysis, { top: false, outputOnly: flags.outputOnly })
    analyzeSelect(stmt.rarg, scope, analysis, { top: false, outputOnly: flags.outputOnly })
    analyzeOrdering(stmt, scope, analysis)
    return undefined
  }
  analysis.scopes.set(stmt, scope)
  addCalledReads(stmt, analysis)

  // This scope's own tables first: subqueries below derive their routes from them.
  const from: FromItems = {
    select: stmt,
    scope,
    analysis,
    filters: [],
    outerJoins: [],
    extendedSides: [],
    subqueries: [],
    flags,
    analyzeSelect,
    analyzeExpression,
  }
  for (const item of (stmt.fromClause ?? []) as Node[]) addFromItem(item, false, from)
  addComputedFields(stmt, scope, analysis)
  for (const conjunct of splitAnd(stmt.whereClause)) from.filters.push({ conjunct })
  asInnerJoins(from.outerJoins, from.filters, scope, analysis.operands)
  const edges = applyFilters(from.filters, scope, analysis.operands)
  scope.edges = edges

  for (const analyzeSubquery of from.subqueries) analyzeSubquery()
  for (const filter of from.filters) analyzeFilter(filter, scope, analysis, flags)
  // An item a page is ordered by decides which outer rows the page holds.
  const ordered = flags.top ? pageOrder(stmt, scope) : []
  const targets = flags.pulledUp ? [] : ((stmt.targetList ?? []) as Node[])
  for (const target of targets) {
    const ordersPage = ordered.includes(undefined) || ordered.includes(target.ResTarget.val)
    analyzeExpression(target, scope, analysis, { outputOnly: flags.outputOnly || (flags.top && !ordersPage) })
  }
  for (const clause of [stmt.groupClause, stmt.havingClause, stmt.distinctClause, stmt.windowClause, stmt.valuesLists])
    analyzeExpression(clause, scope, analysis, { outputOnly: flags.outputOnly })
  analyzeOrdering(stmt, scope, analysis)
  if (flags.top) unpairFilteredSides(from.filters, ordered, from.extendedSides, scope)
  tieAliases(edges, flags)
  return scope
}

function scopeIn(parent: Scope | undefined, { outputOnly }: { outputOnly: boolean }): Scope {
  const inView = parent?.inView ?? false
  return { parent, aliases: new Map(), opaque: new Set(), outputOnly, inView, edges: [] }
}

/** The scope around `stmt` with its `WITH` queries in it, each in a scope of its own inside the one before, whose name
 *  it can use. One that only filters a table is read where it's named (`addTable()`), any other is analyzed here. */
function analyzeCtes(
  stmt: Node,
  parent: Scope | undefined,
  analysis: Analysis,
  flags: { outputOnly: boolean },
): Scope | undefined {
  const { ctes = [], recursive = false } = stmt.withClause ?? {}
  let around = parent
  const queries = (ctes as Node[]).map((cte) => cte.CommonTableExpr as Node)
  // Each of a `WITH RECURSIVE` can use the name of any, its own too.
  if (recursive) for (const { ctename } of queries) around = { ...scopeIn(around, flags), cte: { name: ctename } }
  for (const { ctename, ctequery, aliascolnames } of queries) {
    const select = ctequery.SelectStmt as Node | undefined
    const filtersOne = select && !recursive && !aliascolnames?.length && filtersOneTable(select)
    if (!select) readsEverything(analysis)
    else if (!filtersOne) analyzeSelect(select, around, analysis, { top: false, ...flags })
    if (!recursive)
      around = { ...scopeIn(around, flags), cte: { name: ctename, select: filtersOne ? select : undefined } }
  }
  return around
}

/** Postgres reads `t.f`, `t` without a column `f`, as the call `f(t)`. */
function addComputedFields(stmt: Node, scope: Scope, analysis: Analysis): void {
  walk(stmt, (key, value) => {
    if (key === 'ColumnRef') {
      const [name = '', qualifier] = namesOf(value.fields).reverse()
      const alias = qualifier === undefined ? undefined : aliasNamed(qualifier, scope)
      if (alias && !alias.columns.has(name) && analysis.catalog.functions.has(name)) {
        referencesAll(alias)
        addCalledReads({ FuncCall: { funcname: value.fields } }, analysis)
      }
    }
    // Analyzed on its own.
    return key !== 'SelectStmt'
  })
}

function aliasNamed(name: string, scope: Scope): Scoped | undefined {
  for (let s: Scope | undefined = scope; s; s = s.parent) {
    if (s.opaque.has(name)) return undefined
    const alias = s.aliases.get(name)
    if (alias) return alias
  }
  return undefined
}

/** Adds the tables the functions `stmt` calls read. */
function addCalledReads(stmt: Node, analysis: Analysis): void {
  const called = readsOfCalls(stmt, analysis.catalog)
  if (called === 'all') readsEverything(analysis)
  else
    for (const id of called) {
      readsTable(id, analysis)
      const table = analysis.catalog.tables.get(id)
      assert(table)
      addAlsoReads(table, analysis)
    }
}

/** Analyzes a filter's subqueries: an `EXISTS` or an `IN` of the outer `WHERE`, or the opposite of one, filters the
 *  read's rows by a table of its own. */
function analyzeFilter(filter: Filter, scope: Scope, analysis: Analysis, flags: Flags): void {
  const { conjunct, nullableOnly } = filter
  const subFlags = { top: false, outputOnly: flags.outputOnly }
  const filtering = flags.top && !nullableOnly ? filteringSublink(conjunct) : undefined
  if (!filtering) {
    analyzeSublinks(conjunct, scope, analysis, subFlags)
    return
  }
  const { testexpr, subselect } = filtering.sublink
  if (testexpr) analyzeExpression(testexpr, scope, analysis, subFlags)
  filterBySubquery(filtering, analyzeSelect(subselect.SelectStmt, scope, analysis, subFlags), scope, analysis)
}

/** Ties each alias to the one an equality names: an output-only subquery's table to the outer row it fills, an outer
 *  join's null-extended side to the rows it attaches to, an inner join's sides to each other. */
function tieAliases(edges: Edge[], { outputOnly }: Flags): void {
  for (const { alias, column, other, otherColumn } of edges) {
    const correlation = { column, parent: other, parentColumn: otherColumn }
    if (outputOnly && other.role === 'top') {
      alias.role = 'child'
      alias.correlations.push(correlation)
    }
    if (alias.role === 'top' && alias.nullable && other.role === 'top' && !other.nullable)
      alias.partners.push(correlation)
    if (alias.role === 'top' && !alias.nullable && other.role === 'top' && !other.nullable)
      alias.joins.push({ column, partner: other, partnerColumn: otherColumn })
  }
}

function analyzeOrdering(stmt: Node, scope: Scope, analysis: Analysis): void {
  for (const clause of [stmt.sortClause, stmt.limitCount, stmt.limitOffset])
    analyzeExpression(clause, scope, analysis, { outputOnly: scope.outputOnly })
}

/** Analyzes the subqueries in `node`, and marks the columns it uses. */
function analyzeExpression(node: unknown, scope: Scope, analysis: Analysis, flags: { outputOnly: boolean }): void {
  analyzeSublinks(node, scope, analysis, flags)
  markReferenced(node, scope)
}

function analyzeSublinks(node: unknown, scope: Scope, analysis: Analysis, { outputOnly }: { outputOnly: boolean }) {
  walk(node, (key, value) => {
    if (key !== 'SubLink') return true
    analyzeSelect(value.subselect.SelectStmt, scope, analysis, { top: false, outputOnly })
    if (value.testexpr) analyzeExpression(value.testexpr, scope, analysis, { outputOnly })
    return false
  })
}
