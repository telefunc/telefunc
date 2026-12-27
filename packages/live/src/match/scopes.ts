export { analyzeSelect }

import { isRowsRead, readsOfCalls, type Catalog, type Column, type Table } from '../core/catalog.js'
import { names, quote, splitAnd, unqualifiedName, walk, type Node, type RangeVar } from '../core/tree.js'
import { assert } from '../util/assert.js'
import { compareAlike } from '../core/types.js'
import { ALWAYS } from './condition.js'
import {
  applyFilters,
  deriveRoutes,
  markReferenced,
  ownAliases,
  referencesAll,
  resolveColumn,
  sortExpressions,
  sqlOf,
  usingEquality,
  type Filter,
} from './filters.js'
import type { Analysis, Edge, Lineage, Scope, Scoped } from './readShape.js'

/** `top`: the outer `SELECT`, whose tables' rows are the result's. `outputOnly`: a subquery that only fills columns of
 *  the outer rows. */
type Flags = { top: boolean; outputOnly: boolean }

/** What a scope's `FROM` items add besides its tables: the conditions of their joins, and the subqueries to analyze
 *  once the scope's own tables are known. `select`: the `SELECT` of the scope. */
type FromItems = {
  select: Node
  scope: Scope
  analysis: Analysis
  filters: Filter[]
  subqueries: (() => void)[]
  flags: Flags
}

// ── Scopes ──

/** Returns the scope of a plain `SELECT … FROM`, `undefined` for a set operation or `VALUES`. */
function analyzeSelect(stmt: Node, parent: Scope | undefined, analysis: Analysis, flags: Flags): Scope | undefined {
  const { outputOnly } = flags
  const scope = scopeIn(analyzeCtes(stmt, parent, analysis, { outputOnly }), { outputOnly })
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
  const from: FromItems = { select: stmt, scope, analysis, filters: [], subqueries: [], flags }
  for (const item of (stmt.fromClause ?? []) as Node[]) addFromItem(item, false, from)
  for (const conjunct of splitAnd(stmt.whereClause)) from.filters.push({ conjunct })
  const edges = applyFilters(from.filters, scope, analysis.operands)
  scope.edges = edges

  for (const analyzeSubquery of from.subqueries) analyzeSubquery()
  for (const filter of from.filters) analyzeFilter(filter, scope, analysis, flags)
  // An item a page is ordered by decides which outer rows the page holds.
  const ordered = flags.top ? pageOrder(stmt, scope) : []
  for (const target of (stmt.targetList ?? []) as Node[]) {
    const ordersPage = ordered.includes(undefined) || ordered.includes(target.ResTarget.val)
    analyzeExpression(target, scope, analysis, { outputOnly: flags.outputOnly || (flags.top && !ordersPage) })
  }
  for (const clause of [stmt.groupClause, stmt.havingClause, stmt.distinctClause, stmt.windowClause, stmt.valuesLists])
    analyzeExpression(clause, scope, analysis, { outputOnly: flags.outputOnly })
  analyzeOrdering(stmt, scope, analysis)
  if (flags.top) unpairFilteredSides(from)
  tieAliases(edges, flags)
  return scope
}

function scopeIn(parent: Scope | undefined, { outputOnly }: { outputOnly: boolean }): Scope {
  return { parent, aliases: new Map(), opaque: new Set(), lineages: new Map(), outputOnly, edges: [] }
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

/** Analyzes a filter's subqueries: an `EXISTS`, a `NOT EXISTS` or an `IN` of the outer `WHERE` filters the read's
 *  rows by a table of its own. */
function analyzeFilter(filter: Filter, scope: Scope, analysis: Analysis, flags: Flags): void {
  const { conjunct, nullableOnly } = filter
  const subFlags = { top: false, outputOnly: flags.outputOnly }
  const outer = flags.top && !nullableOnly
  const sublink = conjunct.SubLink
  const negated = conjunct.BoolExpr?.boolop === 'NOT_EXPR' ? conjunct.BoolExpr.args[0].SubLink : undefined
  if (outer && sublink?.subLinkType === 'EXISTS_SUBLINK') analyzeExists(sublink, scope, analysis, subFlags)
  else if (outer && negated?.subLinkType === 'EXISTS_SUBLINK')
    analyzeExists(negated, scope, analysis, { ...subFlags, negated: true })
  else if (outer && isInSubquery(sublink)) analyzeIn(sublink, scope, analysis, subFlags)
  else analyzeSublinks(conjunct, scope, analysis, subFlags)
}

/** A null-extended side tested past its join's `ON` (in the `WHERE`, an inner join's `ON`, or the order of a page) may
 *  take the outer rows it attaches to out of the result, or bring them in: its rows are judged by its condition alone,
 *  not by those rows, but for an anti join's (`antiJoin()`). */
function unpairFilteredSides(from: FromItems): void {
  const tests = pastJoins(from)
  for (const [name, alias] of from.scope.aliases) {
    const has = (column: string) => column === name || alias.table.column.has(column)
    if (!alias.nullable || alias.role !== 'top') continue
    const testing = tests.filter((test) => mayUse([test], name, has))
    if (testing.length === 0) continue
    alias.role = 'other'
    const edge = antiJoin(alias, testing, from)
    if (edge) filters(edge, 'anti', from.scope)
  }
}

/** `a LEFT JOIN b ON b.x = a.y AND … WHERE b.z IS NULL`, `z` a column no row of `b` has a `NULL` in, or `x`: as
 *  `NOT EXISTS (SELECT … FROM b WHERE b.x = a.y AND …)`. Returns `b.x = a.y`. */
function antiJoin(alias: Scoped, tests: (Node | undefined)[], { scope, filters }: FromItems): Edge | undefined {
  const [edge, ...others] = scope.edges.filter((e) => e.alias === alias)
  const on = filters.filter((filter) => filter.nullableOnly?.includes(alias)).map((filter) => filter.conjunct)
  if (!edge || others.length > 0 || outerReferences(on, scope, [alias]) !== 1) return undefined
  const isNull = tests.every((test) => {
    if (test?.NullTest?.nulltesttype !== 'IS_NULL' || !test.NullTest.arg.ColumnRef) return false
    const found = resolveColumn(test.NullTest.arg, scope)
    return found?.alias === alias && (found.column === edge.column || found.column.notNull)
  })
  return isNull ? edge : undefined
}

/** What tests the rows past their joins' `ON`: the `WHERE`, an inner join's `ON`, and the order of a page. */
function pastJoins({ select, scope, filters }: FromItems): (Node | undefined)[] {
  const tests = filters.filter((filter) => !filter.nullableOnly).map((filter) => filter.conjunct)
  return [...tests, ...pageOrder(select, scope)]
}

/** The expressions a page is ordered by (`sortExpressions()`); none without `LIMIT` or `OFFSET`. */
function pageOrder(select: Node, scope: Scope): (Node | undefined)[] {
  return select.limitCount || select.limitOffset ? sortExpressions(select, scope) : []
}

/** Whether `nodes` may use a column of the alias `name`, in their subqueries too: a column it `has`, unqualified. An
 *  `undefined` node may use any. */
function mayUse(nodes: (Node | undefined)[], name: string | undefined, has: (column: string) => boolean): boolean {
  if (nodes.includes(undefined)) return true
  let uses = false
  walk(nodes, (key, value) => {
    if (key !== 'ColumnRef') return
    const qualifier = names(value.fields).at(-2)
    if (qualifier === undefined ? has(unqualifiedName(value.fields)) : qualifier === name) uses = true
  })
  return uses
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

// ── FROM items ──

function addFromItem(item: Node, nullable: boolean, from: FromItems): Scoped[] {
  const { scope, analysis, subqueries, flags } = from
  if (item.RangeVar) return addTable(item.RangeVar as RangeVar, nullable, from)
  if (item.JoinExpr) return addJoin(item.JoinExpr, nullable, from)
  if (item.RangeSubselect) return addSubselect(item.RangeSubselect, nullable, from)
  if (item.RangeTableSample) {
    const { relation, args, repeatable } = item.RangeTableSample
    subqueries.push(() => analyzeSublinks([args, repeatable], scope, analysis, { outputOnly: flags.outputOnly }))
    // Which rows a sample keeps can't be told from the rows: any matching row may change the result.
    return addFromItem(relation, nullable, { ...from, flags: { ...flags, top: false } })
  }
  if (item.RangeFunction) {
    const { functions, alias } = item.RangeFunction
    // Its arguments may read the columns of the tables before it (`json_each(t.tags)`), and subqueries.
    subqueries.push(() => analyzeExpression(functions, scope, analysis, { outputOnly: flags.outputOnly }))
    if (alias) scope.opaque.add(alias.aliasname)
    return []
  }
  readsEverything(analysis)
  return []
}

/** A table, a view read as its table, or a CTE (whose columns are unknown here). */
function addTable(rv: RangeVar, nullable: boolean, from: FromItems): Scoped[] {
  const { scope, analysis, flags } = from
  const name = rv.alias?.aliasname ?? rv.relname
  const cte = rv.schemaname ? undefined : cteNamed(rv.relname, scope)
  if (cte) {
    const lineage = cte.select && pullUp(cte.select, cte.around, analysis, { top: false, outputOnly: flags.outputOnly })
    if (lineage && !rv.alias?.colnames) return addLineage(name, lineage, nullable, from)
    scope.opaque.add(name)
    return []
  }
  const table = analysis.catalog.find(rv, analysis.searchPath)
  if (!table) {
    const named = analysis.catalog.named(rv, analysis.searchPath)
    // A schema change is one to any table.
    if (named.length === 0 && analysis.catalog.describesSchema(rv)) readsTable('*', analysis)
    else readsAny(named, analysis)
    scope.opaque.add(name)
    return []
  }
  // `t AS a (x, y)` names its columns anew: its rows are read whole.
  if (rv.alias?.colnames) {
    readsAny([table], analysis)
    scope.opaque.add(name)
    return []
  }
  const view = viewLineage(table, analysis, flags)
  if (view) {
    view.alias.isView = true
    return addLineage(name, view, nullable, from)
  }
  addAlsoReads(table, analysis)
  const alias: Scoped = {
    name,
    table,
    nullable,
    condition: ALWAYS,
    routes: [],
    referenced: new Set(),
    role: flags.top ? 'top' : 'other',
    correlations: [],
    partners: [],
    joins: [],
  }
  scope.aliases.set(name, alias)
  analysis.aliases.push(alias)
  return [alias]
}

/** A view read as its table, when its definition only filters one (`filtersOneTable()`). */
function viewLineage(table: Table, analysis: Analysis, flags: Flags): Lineage | undefined {
  if (!table.definition || !filtersOneTable(table.definition)) return undefined
  const lineage = pullUp(table.definition, undefined, analysis, { top: false, outputOnly: flags.outputOnly })
  // Read for the functions its definition calls: whether they're volatile or write (`Table.volatile`, `writes`).
  if (lineage) readsTable(table.id, analysis)
  return lineage
}

/** A view, a `WITH` query or a subquery read as its table, named `name`: its rows are the outer rows' as the table's
 *  would be, when it lists what tells them apart. */
function addLineage(name: string, lineage: Lineage, nullable: boolean, { scope, flags }: FromItems): Scoped[] {
  const { alias, columns } = lineage
  scope.lineages.set(name, lineage)
  alias.nullable = nullable
  alias.name = name
  alias.listedAs = new Map([...columns].map(([listed, column]) => [column.name, listed]))
  if (flags.top && !nullable && alias.table.primaryKey.every((key) => alias.listedAs?.has(key))) alias.role = 'top'
  return [alias]
}

/** A join's sides; its `ON` and `USING` conditions filter both sides' rows, or the null-extended side's alone. */
function addJoin(join: Node, nullable: boolean, from: FromItems): Scoped[] {
  if (join.alias) return addNamedJoin(join, nullable, from)
  const { scope } = from
  const type = join.jointype as string
  const unlisted = scope.opaque.size + scope.lineages.size
  const leftNullable = nullable || type === 'JOIN_RIGHT' || type === 'JOIN_FULL'
  // spellcheck-ignore: `larg` is the parse tree's name
  const left = addFromItem(join.larg, leftNullable, from)
  const rightNullable = nullable || type === 'JOIN_LEFT' || type === 'JOIN_FULL'
  const right = addFromItem(join.rarg, rightNullable, from)
  // An `ON` condition decides which rows of the null-extended side join; the other side's rows appear anyway.
  let filtered: Scoped[] | undefined = []
  if (type === 'JOIN_INNER') filtered = undefined
  else if (type === 'JOIN_LEFT') filtered = right
  else if (type === 'JOIN_RIGHT') filtered = left
  for (const conjunct of splitAnd(join.quals)) from.filters.push({ conjunct, nullableOnly: filtered })
  const known = scope.opaque.size + scope.lineages.size === unlisted
  for (const column of joinedColumns(join, left, right, known)) {
    const conjunct = usingEquality(column, left, right)
    if (conjunct) from.filters.push({ conjunct, nullableOnly: filtered })
  }
  return [...left, ...right]
}

/** `(a JOIN b …) AS j` hides `a` and `b`: their rows are read whole, as `j`'s, whose columns are unknown here. */
function addNamedJoin(join: Node, nullable: boolean, from: FromItems): Scoped[] {
  const { scope } = from
  const before = new Set([...scope.aliases.keys(), ...scope.lineages.keys(), ...scope.opaque])
  addJoin({ ...join, alias: undefined }, nullable, from)
  for (const [name, alias] of scope.aliases) {
    if (before.has(name)) continue
    hide(alias)
    scope.aliases.delete(name)
  }
  for (const [name, lineage] of scope.lineages) {
    if (before.has(name)) continue
    hide(lineage.alias)
    scope.lineages.delete(name)
  }
  for (const name of scope.opaque) if (!before.has(name)) scope.opaque.delete(name)
  scope.opaque.add(join.alias.aliasname)
  return []
}

/** The columns a join's `USING` names, or those both sides of a `NATURAL` join have. A side whose columns aren't all
 *  `known` may have any column in common with the other: every column of both sides counts as used. */
function joinedColumns(join: Node, left: Scoped[], right: Scoped[], known: boolean): string[] {
  if (!join.isNatural) return names(join.usingClause)
  if (known) return commonColumns(left, right)
  for (const alias of [...left, ...right]) referencesAll(alias)
  return []
}

/** The names of the columns both sides of a `NATURAL` join have. */
function commonColumns(left: Scoped[], right: Scoped[]): string[] {
  const has = (side: Scoped[], name: string) => side.some((alias) => alias.table.column.has(name))
  return left.flatMap((alias) => alias.table.columns.map((c) => c.name)).filter((name) => has(right, name))
}

function hide(alias: Scoped): void {
  alias.role = 'other'
  referencesAll(alias)
}

/** A subquery in `FROM`: read as its table when it only filters one, else analyzed once the scope's own tables are
 *  known, its columns unknown here. */
function addSubselect(sub: Node, nullable: boolean, from: FromItems): Scoped[] {
  const { scope, analysis, subqueries, flags } = from
  if (!sub.lateral && sub.alias && !sub.alias.colnames && filtersOneTable(sub.subquery.SelectStmt)) {
    const lineage = pullUp(sub.subquery.SelectStmt, scope.parent, analysis, {
      top: false,
      outputOnly: flags.outputOnly,
    })
    if (lineage) return addLineage(sub.alias.aliasname, lineage, nullable, from)
    scope.opaque.add(sub.alias.aliasname)
    return []
  }
  subqueries.push(() => {
    const outputOnly = flags.outputOnly || (sub.lateral && nullable && flags.top && onlyFills(sub, from))
    analyzeSelect(sub.subquery.SelectStmt, sub.lateral ? scope : scope.parent, analysis, { top: false, outputOnly })
  })
  if (sub.alias) scope.opaque.add(sub.alias.aliasname)
  return []
}

/** Whether a null-extended `LATERAL` subquery of the outer `FROM` only fills columns of the outer rows: nothing past
 *  the joins tests its columns, and before an `OFFSET` it joins each outer row to one row at most. */
function onlyFills(sub: Node, from: FromItems): boolean {
  const { select, scope } = from
  const name = sub.alias?.aliasname
  // An unqualified column no table of the scope has is the subquery's.
  const has = (column: string) => column === name || !ownAliases(scope).some((a) => a.table.column.has(column))
  if (mayUse(pastJoins(from), name, has)) return false
  // An outer row skipped as several rows moves the page.
  return !select.limitOffset || atMostOneRow(sub.subquery.SelectStmt)
}

/** Whether a `SELECT` returns one row at most: under `LIMIT` 0 or 1, without `WITH TIES`. An aggregate of all its rows
 *  may still return several: a function returning a set expands its one row (`generate_series(1, count(*))`). */
function atMostOneRow(select: Node): boolean {
  if (select.op && select.op !== 'SETOP_NONE') return false
  if (select.limitOption === 'LIMIT_OPTION_WITH_TIES') return false
  return Boolean(select.limitCount?.A_Const?.ival) && (select.limitCount.A_Const.ival.ival ?? 0) <= 1
}

/** Whether a `SELECT` only filters one table's rows and lists its columns: `SELECT a, b AS c FROM t WHERE …`. A
 *  subquery or a view of one is read as its table (`pullUp()`). */
function filtersOneTable(select: Node): boolean {
  if ((select.op && select.op !== 'SETOP_NONE') || select.withClause || select.valuesLists) return false
  if (select.groupClause || select.havingClause || select.distinctClause || select.windowClause) return false
  if (select.limitCount || select.limitOffset || select.fromClause?.length !== 1 || !select.fromClause[0].RangeVar)
    return false
  const targets = (select.targetList ?? []) as Node[]
  return targets.length > 0 && targets.every((target) => target.ResTarget.val.ColumnRef)
}

/** A subquery of `filtersOneTable()`, analyzed in `parent`: its rows are rows of its table, so a condition on its
 *  columns is one on the table's. `undefined` when it names no one table, or two columns alike. */
function pullUp(select: Node, parent: Scope | undefined, analysis: Analysis, flags: Flags): Lineage | undefined {
  const scope = analyzeSelect(select, parent, analysis, flags)
  assert(scope)
  // Its table, or a view or subquery it reads in turn.
  const [alias, ...more] = ownAliases(scope)
  if (!alias || more.length > 0 || scope.opaque.size > 0) return undefined
  const [lineage] = scope.lineages.values()
  const all = lineage ? [...lineage.columns] : alias.table.columns.map((column) => [column.name, column] as const)
  const columns = new Map<string, Column>()
  for (const target of select.targetList as Node[]) {
    const { name, val } = target.ResTarget
    const listed = unqualifiedName(val.ColumnRef.fields)
    const found = listed === '*' ? undefined : resolveColumn(val, scope)
    if (listed !== '*' && found?.alias !== alias) return undefined
    for (const [as, column] of found ? [[(name as string | undefined) ?? listed, found.column] as const] : all) {
      if (columns.has(as)) return undefined
      columns.set(as, column)
    }
  }
  return { alias, columns }
}

/** The `WITH` query `name` means in `scope`, and the scope around it. */
function cteNamed(name: string, scope: Scope): { select?: Node | undefined; around: Scope | undefined } | undefined {
  for (let s: Scope | undefined = scope; s; s = s.parent)
    if (s.cte?.name === name) return { select: s.cte.select, around: s.parent }
  return undefined
}

// ── Subqueries filtering the outer rows ──

/** `EXISTS (SELECT … FROM child WHERE child.x = outer.y AND …)` in the outer `WHERE`: an outer row is in the result
 *  while the subquery finds rows for it, or for `NOT EXISTS` (`negated`) while it finds none. Needs one child table,
 *  tied to the outer rows by one equality only, each of its rows one row of the subquery. */
function analyzeExists(sublink: Node, scope: Scope, analysis: Analysis, flags: Flags & { negated?: boolean }): void {
  const subquery = sublink.subselect.SelectStmt
  const child = oneTableOf(subquery, analyzeSelect(subquery, scope, analysis, flags), analysis.catalog)
  if (!child) return
  const [outer, ...others] = child.sub.edges.filter((e) => e.alias === child.alias && e.other !== child.alias)
  if (!outer || others.length > 0 || outerReferences(subquery.whereClause, child.sub) !== 1) return
  // A row found takes its outer row out: nothing to count.
  if (flags.negated) {
    filters(outer, 'anti', scope)
    return
  }
  const text = analysis.text && analysis.catalog.dialect.parenthesizedAt(analysis.text, sublink.location)
  if (text) counted(outer, `(SELECT CAST(count(*) AS TEXT) FROM ${text} AS "__live_e")`, scope)
}

/** `outer.y IN (SELECT child.x FROM child WHERE …)`, or `= ANY (…)`, in the outer `WHERE`: as `EXISTS (… AND child.x =
 *  outer.y)`, the subquery referencing no outer row. */
function analyzeIn(sublink: Node, scope: Scope, analysis: Analysis, flags: Flags) {
  analyzeExpression(sublink.testexpr, scope, analysis, { outputOnly: flags.outputOnly })
  const subquery = sublink.subselect.SelectStmt
  const child = oneTableOf(subquery, analyzeSelect(subquery, scope, analysis, flags), analysis.catalog)
  // Each listed value is one row of the table: no `DISTINCT` or `LIMIT` picks among them.
  if (!child || subquery.distinctClause || subquery.limitCount || subquery.limitOffset) return
  const [target, ...more] = subquery.targetList as Node[]
  assert(target)
  const listed = target.ResTarget.val.ColumnRef ? resolveColumn(target.ResTarget.val, child.sub) : undefined
  const outer = sublink.testexpr.ColumnRef ? resolveColumn(sublink.testexpr, scope) : undefined
  if (more.length > 0 || listed?.alias !== child.alias || !outer || outerReferences(subquery, child.sub) !== 0) return
  if (!compareAlike(outer.column, listed.column)) return
  const text = analysis.text && analysis.catalog.dialect.parenthesizedAt(analysis.text, sublink.location)
  if (!text) return
  // The subquery's column is named as Postgres and SQLite name a column reference's.
  const name = quote(target.ResTarget.name ?? listed.column.name)
  const value = sqlOf(outer.alias, outer.column)
  const edge = { alias: child.alias, column: listed.column, other: outer.alias, otherColumn: outer.column }
  const countQuery = `(SELECT CAST(count(*) AS TEXT) FROM ${text} AS "__live_e" WHERE ${value} = "__live_e".${name})`
  if (counted(edge, countQuery, scope)) deriveRoutes([edge])
}

/** The one table of a subquery of `sub`'s scope, from a plain `FROM` of it: each of its rows is one row of the
 *  subquery. */
function oneTableOf(
  subquery: Node,
  sub: Scope | undefined,
  catalog: Catalog,
): { alias: Scoped; sub: Scope } | undefined {
  if (sub?.aliases.size !== 1 || sub.opaque.size > 0 || sub.lineages.size > 0) return
  if (!isRowsRead(subquery, catalog)) return
  // A sample (`TABLESAMPLE`) may keep other rows when the count runs it again.
  if (!subquery.fromClause[0].RangeVar) return
  const [alias] = sub.aliases.values()
  assert(alias)
  return { alias, sub }
}

/** The subquery's table `edge.alias` filters the outer rows of `edge.other` by how many of its rows `countQuery` finds
 *  for each, when they are rows of the read's result. */
function counted(edge: Edge, countQuery: string, scope: Scope): boolean {
  if (!filters(edge, 'exists', scope)) return false
  edge.alias.countQuery = countQuery
  edge.other.joins.push({ column: edge.otherColumn, partner: edge.alias, partnerColumn: edge.column })
  return true
}

/** The subquery's table `edge.alias` filters the outer rows of `edge.other` as `role` says, when they are rows of the
 *  read's result. */
function filters(edge: Edge, role: 'exists' | 'anti', scope: Scope): boolean {
  const { alias: child, column, other, otherColumn } = edge
  if (!ownAliases(scope).includes(other) || other.role !== 'top' || other.nullable) return false
  child.role = role
  child.correlations.push({ column, parent: other, parentColumn: otherColumn })
  return true
}

/** `x IN (SELECT …)` or `x = ANY (SELECT …)`. */
function isInSubquery(sublink: Node | undefined): boolean {
  if (sublink?.subLinkType !== 'ANY_SUBLINK') return false
  const operator = names(sublink.operName)
  return operator.length === 0 || (operator.length === 1 && operator[0] === '=')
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

// ── Tables read besides ──

function addAlsoReads(table: Table, analysis: Analysis, seen = new Set<string>()): void {
  if (analysis.alsoReads === 'all' || seen.has(table.id)) return
  seen.add(table.id)
  if (table.alsoReads === 'all') return readsEverything(analysis)
  for (const id of table.alsoReads) {
    analysis.alsoReads.add(id)
    const other = analysis.catalog.tables.get(id)
    if (other) addAlsoReads(other, analysis, seen)
  }
}

/** A name that may mean any of `tables` (`Catalog.named()`): a change to any of them counts, and to any table when
 *  none is known. */
function readsAny(tables: Table[], analysis: Analysis): void {
  if (tables.length === 0) return readsEverything(analysis)
  for (const table of tables) {
    readsTable(table.id, analysis)
    addAlsoReads(table, analysis)
  }
}

function readsTable(id: string, analysis: Analysis): void {
  if (analysis.alsoReads !== 'all') analysis.alsoReads.add(id)
}

function readsEverything(analysis: Analysis): void {
  analysis.alsoReads = 'all'
}
