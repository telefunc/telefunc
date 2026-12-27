export { analyzeSelect }

import { readsOfCalls, type Column, type Table } from '../core/catalog.js'
import { names, splitAnd, unqualifiedName, walk, type Node, type RangeVar } from '../core/tree.js'
import { assert } from '../util/assert.js'
import { addAlsoReads, readsAny, readsEverything, readsTable } from './alsoReads.js'
import { ANY_ROW, EVERY_ROW, type Condition } from './condition.js'
import { applyFilters, markReferenced, referencesAll, resolveColumn, usingEquality, type Filter } from './filters.js'
import {
  asInnerJoins,
  extendedSides,
  mayUse,
  pageOrder,
  pastJoins,
  testedItems,
  unpairFilteredSides,
  type ExtendedSide,
  type JoinSide,
  type OuterJoin,
} from './outerJoins.js'
import type { Analysis, Edge, Scope, Scoped } from './readShape.js'
import { rowSecurityCondition } from './rowSecurity.js'
import { filterBySubquery, filteringSublink } from './subqueryFilters.js'

/** `top`: the outer `SELECT`, whose tables' rows are the result's. `outputOnly`: a subquery that only fills columns of
 *  the outer rows. */
type Flags = { top: boolean; outputOnly: boolean }

/** `pulledUp`: a subquery read as its table, whose select list only names columns for the statement around it to use;
 *  `ofView`: a view's query. */
type SelectFlags = Flags & { pulledUp?: boolean; ofView?: boolean }

/** What a scope's `FROM` items add besides its tables: the conditions of their joins, and the subqueries to analyze
 *  once the scope's own tables are known. `select`: the `SELECT` of the scope. */
type FromItems = {
  select: Node
  scope: Scope
  analysis: Analysis
  filters: Filter[]
  outerJoins: OuterJoin[]
  extendedSides: ExtendedSide[]
  subqueries: (() => void)[]
  flags: Flags
  /** Analyzes a subquery of an item, in the scope around it. */
  analyzeSelect(select: Node, parent: Scope | undefined, analysis: Analysis, flags: SelectFlags): Scope | undefined
  /** Analyzes an item's arguments. */
  analyzeExpression(node: unknown, scope: Scope, analysis: Analysis, flags: { outputOnly: boolean }): void
}

// ── Scopes ──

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
      const [name = '', qualifier] = names(value.fields).reverse()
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

// ── FROM items ──

function addFromItem(item: Node, nullable: boolean, from: FromItems): Scoped[] {
  const { scope, analysis, subqueries, flags, analyzeExpression } = from
  if (item.RangeVar) return addTable(item.RangeVar as RangeVar, nullable, from)
  if (item.JoinExpr) return addJoin(item.JoinExpr, nullable, from)
  if (item.RangeSubselect) return addSubselect(item.RangeSubselect, nullable, from)
  if (item.RangeTableSample) {
    const { relation, args, repeatable } = item.RangeTableSample
    subqueries.push(() => analyzeExpression([args, repeatable], scope, analysis, { outputOnly: flags.outputOnly }))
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
    return addPulledUp(cte.select, cte.around, { ...rv.alias, aliasname: name }, nullable, from)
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
  const view = table.definition && pullUp(table.definition, undefined, from, { ofView: true })
  if (view) {
    view.isView = true
    // Read for the functions its definition calls: whether they're volatile or write (`Table.volatile`, `writes`).
    readsTable(table.id, analysis)
    return addAlias(view, { name, nullable }, from)
  }
  addAlsoReads(table, analysis)
  const alias: Scoped = {
    name,
    table,
    columns: table.column,
    nullable,
    condition: seenRows(table, from),
    routes: [],
    referenced: new Set(table.policyColumns),
    role: flags.top ? 'top' : 'other',
    correlations: [],
    partners: [],
    joins: [],
  }
  analysis.aliases.push(alias)
  return addAlias(alias, { name, nullable }, from)
}

/** Which rows of `table` a read sees: those its row-level security lets it. Read through a view, the policies of the
 *  view's owner apply, and `FOR UPDATE` those for an `UPDATE` too: any row may be hidden then. */
function seenRows({ rowSecurity, column }: Table, { select, scope, analysis }: FromItems): Condition {
  if (!rowSecurity) return EVERY_ROW
  if (scope.inView || select.lockingClause) return ANY_ROW
  return rowSecurityCondition(rowSecurity, column, analysis.operands)
}

/** The table of an item of the scope's `FROM`, by the item's name: its rows are the outer rows' when the item lists
 *  what tells them apart. */
function addAlias(
  alias: Scoped,
  item: Pick<Scoped, 'name' | 'nullable'>,
  { select, scope, flags }: FromItems,
): Scoped[] {
  Object.assign(alias, item)
  scope.aliases.set(item.name, alias)
  const listed = new Set([...alias.columns.values()].map((column) => column.name))
  if (flags.top && (select.distinctClause || alias.table.primaryKey.every((key) => listed.has(key)))) alias.role = 'top'
  return [alias]
}

/** A join's sides; its `ON` and `USING` conditions filter both sides' rows, or the null-extended side's alone. */
function addJoin(join: Node, nullable: boolean, from: FromItems): Scoped[] {
  if (join.alias) return addNamedJoin(join, nullable, from)
  const { scope } = from
  const type = join.jointype as string
  const unlisted = scope.opaque.size
  const leftNullable = nullable || type === 'JOIN_RIGHT' || type === 'JOIN_FULL'
  // spellcheck-ignore: `larg` is the parse tree's name
  const [left, leftSide] = addSide(join.larg, leftNullable, from)
  const rightNullable = nullable || type === 'JOIN_LEFT' || type === 'JOIN_FULL'
  const [right, rightSide] = addSide(join.rarg, rightNullable, from)
  // An `ON` condition decides which rows of the null-extended side join; the other side's rows appear anyway.
  let filtered: Scoped[] | undefined = []
  if (type === 'JOIN_INNER') filtered = nullable ? [...left, ...right] : undefined
  else if (type === 'JOIN_LEFT') filtered = right
  else if (type === 'JOIN_RIGHT') filtered = left
  const conditions = joinConditions(join, left, right, scope.opaque.size === unlisted)
  from.extendedSides.push(...extendedSides({ type, nullable, on: conditions }, leftSide, rightSide, scope))
  const conjuncts = conditions.filter((conjunct) => conjunct !== undefined)
  const on = conjuncts.map((conjunct): Filter => ({ conjunct, nullableOnly: filtered }))
  from.filters.push(...on)
  const [side, ...more] = filtered ?? []
  if (side && more.length === 0 && !nullable) from.outerJoins.push({ side, on })
  return [...left, ...right]
}

/** Adds a side of a join to the scope: its tables, and the names it adds. */
function addSide(item: Node, nullable: boolean, from: FromItems): [Scoped[], JoinSide] {
  const before = new Set(namesIn(from.scope))
  const aliases = addFromItem(item, nullable, from)
  return [aliases, { item, names: namesIn(from.scope).filter((name) => !before.has(name)) }]
}

function namesIn({ aliases, opaque }: Scope): string[] {
  return [...aliases.keys(), ...opaque]
}

/** `(a JOIN b …) AS j` hides `a` and `b`: their rows are read whole, as `j`'s, whose columns are unknown here. */
function addNamedJoin(join: Node, nullable: boolean, from: FromItems): Scoped[] {
  const { scope } = from
  const before = new Set(namesIn(scope))
  addJoin({ ...join, alias: undefined }, nullable, from)
  for (const [name, alias] of scope.aliases) {
    if (before.has(name)) continue
    alias.role = 'other'
    referencesAll(alias)
    scope.aliases.delete(name)
  }
  for (const name of scope.opaque) if (!before.has(name)) scope.opaque.delete(name)
  scope.opaque.add(join.alias.aliasname)
  return []
}

/** The conjuncts of a join's `ON`, and the equalities of its `USING` or `NATURAL`: `undefined` for one that can't be
 *  told. `known`: as for `joinedColumns()`. */
function joinConditions(join: Node, left: Scoped[], right: Scoped[], known: boolean): (Node | undefined)[] {
  const columns = joinedColumns(join, left, right, known)
  // Also those of a side joined to one whose columns aren't known here, which gives no equality.
  for (const { columns: listed, referenced } of [...left, ...right])
    for (const name of columns) if (listed.has(name)) referenced.add(listed.get(name)?.name ?? name)
  const equalities = columns.map((column) => usingEquality(column, left, right))
  if (join.isNatural && !known) return [undefined]
  return [...splitAnd(join.quals), ...equalities]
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
  const has = (side: Scoped[], name: string) => side.some((alias) => alias.columns.has(name))
  return left.flatMap((alias) => [...alias.columns.keys()]).filter((name) => has(right, name))
}

/** A subquery in `FROM`: read as its table when it only filters one, else analyzed once the scope's own tables are
 *  known, its columns unknown here. */
function addSubselect(sub: Node, nullable: boolean, from: FromItems): Scoped[] {
  const { scope, analysis, subqueries, flags, analyzeSelect } = from
  if (!sub.lateral && sub.alias && filtersOneTable(sub.subquery.SelectStmt))
    return addPulledUp(sub.subquery.SelectStmt, scope.parent, sub.alias, nullable, from)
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
  const { select, scope, filters, extendedSides } = from
  const name = sub.alias?.aliasname
  const tests = [...pastJoins(filters), ...pageOrder(select, scope)]
  if (mayUse(tests, name, scope) || testedItems(tests, extendedSides, scope).has(name)) return false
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

/** A `WITH` query or a subquery of the scope's `FROM`, analyzed in `parent`: its table when it only filters one, else
 *  a name whose columns are unknown here. */
function addPulledUp(
  select: Node | undefined,
  parent: Scope | undefined,
  { aliasname, colnames }: NonNullable<RangeVar['alias']>,
  nullable: boolean,
  from: FromItems,
): Scoped[] {
  const alias = select && pullUp(select, parent, from)
  if (alias && !colnames) return addAlias(alias, { name: aliasname, nullable }, from)
  // `(SELECT …) AS a (x, y)` names its columns anew: its rows are read whole.
  if (alias) referencesAll(alias)
  from.scope.opaque.add(aliasname)
  return []
}

/** The table of a subquery of `filtersOneTable()`, analyzed in `parent`: its rows are rows of its table, so a condition
 *  on its columns is one on the table's. `undefined` when it only filters no table, or names two columns alike. */
function pullUp(
  select: Node,
  parent: Scope | undefined,
  { analysis, flags, analyzeSelect }: FromItems,
  { ofView = false } = {},
): Scoped | undefined {
  if (!filtersOneTable(select)) return undefined
  const scope = analyzeSelect(select, parent, analysis, {
    top: false,
    outputOnly: flags.outputOnly,
    pulledUp: true,
    ofView,
  })
  assert(scope)
  const [alias] = scope.aliases.values()
  if (!alias) return undefined
  const columns = listedColumns(select, scope, alias)
  if (columns) alias.columns = columns
  else referencesAll(alias)
  return columns && alias
}

/** The columns of `alias`, the one table of `scope`, by the names the select list gives them; `undefined` when it gives
 *  two one name, or lists another. */
function listedColumns(select: Node, scope: Scope, alias: Scoped): Map<string, Column> | undefined {
  const columns = new Map<string, Column>()
  for (const { ResTarget } of select.targetList as Node[]) {
    const { name, val } = ResTarget
    const listed = unqualifiedName(val.ColumnRef.fields)
    const found = listed === '*' ? undefined : resolveColumn(val, scope)
    if (listed !== '*' && found?.alias !== alias) return undefined
    const named = found ? [[(name as string | undefined) ?? listed, found.column] as const] : alias.columns
    for (const [as, each] of named) {
      if (columns.has(as)) return undefined
      columns.set(as, each)
    }
  }
  return columns
}

/** The `WITH` query `name` means in `scope`, and the scope around it. */
function cteNamed(name: string, scope: Scope): { select?: Node | undefined; around: Scope | undefined } | undefined {
  for (let s: Scope | undefined = scope; s; s = s.parent)
    if (s.cte?.name === name) return { select: s.cte.select, around: s.parent }
  return undefined
}
