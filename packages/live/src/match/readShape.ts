export { analyzeRead }
export type { ReadShape, Alias, TopAlias, ChildAlias, ExistsAlias, AntiAlias, Join, Correlation, Route, SortKey, Bound }
export type { HiddenColumn, ScopedRead, Scoped, ScopedJoin, ScopedCorrelation }

import { readsOfCalls, type Catalog, type Column, type Table } from '../core/catalog.js'
import { isAggregateCall, names, quote, splitAnd, walk, type Node, type RangeVar } from '../core/tree.js'
import { compareAlike } from '../core/types.js'
import type { TableSet } from '../core/vocabulary.js'
import {
  allOf,
  ALWAYS,
  arrayItems,
  compileCondition,
  inListCondition,
  type Condition,
  type ValueSource,
} from './condition.js'
import { isOperand, Operands, type Operand } from './operands.js'
import type { TallyShape } from './tallyShape.js'

/** What a `SELECT` reads, from its text alone: one entry per table occurrence, and how to bound it by its result
 *  (`instrument()`). */
type ReadShape = {
  aliases: Alias[]
  /** Tables read without a known filter: views' tables, row-level security policies' tables, user functions. */
  alsoReads: TableSet
  /** Expressions appended to the select list, each in its text form (`Dialect.text()`). */
  hiddenColumns: HiddenColumn[]
  /** For a set operation: each branch's own hidden columns, inserted before its `FROM` (a byte offset). */
  hiddenAt?: { from: number; columns: string[] }[]
  /** A query to run right after the read, on its connection, with the read's parameters at `params`: a tally's
   *  counts, or the join seeds of an empty result (which has no row to carry them). */
  state?: { text: string; params: number[]; onlyWhenEmpty: boolean }
  tally?: TallyShape
  limit?: Bound
  offset?: Bound
  /** The parameters and constants the statement's predicates compare columns with (`Operands`), and the query giving
   *  their values, with the read's parameters at `params`, and whether another connection may give others. */
  operands: Operand[]
  operandQuery?: { text: string; params: number[]; perConnection: boolean }
  /** `undefined`: the order is unknown (no `ORDER BY`), or can't be evaluated on a row (an expression, or columns of
   *  several tables). */
  sort?: SortKey[]
  /** A `SELECT DISTINCT` of one table's columns: each result row carries those columns and how many rows have them. */
  distinct?: { columns: { column: Column; hidden: number }[]; countHidden: number }
}

/** `column`: the column whose values it holds, which keys them; `undefined` for a count or a seed. */
type HiddenColumn = { expression: string; column: Column | undefined }

/** A table occurrence of the read, by how a change to its rows may alter the result. */
type Alias = TopAlias | ChildAlias | ExistsAlias | AntiAlias | (AliasOf & { role: 'other' })

type AliasOf = {
  name: string
  table: Table
  /** On the null-extended side of an outer join: its rows don't decide which rows of the other side appear. */
  nullable: boolean
  /** True on every row that can be part of the result (conditions on this table alone). */
  condition: Condition
  routes: Route[]
  /** The columns the statement uses; `all` for `*` or a whole-row reference. */
  referenced: ReadonlySet<string> | 'all'
}

/** In the outer `FROM` of a read returning rows. */
type TopAlias = AliasOf & {
  role: 'top'
  /** Its primary key's columns, and the hidden columns holding them; none for a `SELECT DISTINCT`. */
  primaryKey: { column: Column; hidden: number }[]
  /** On the null-extended side: the outer rows it attaches to. */
  partners: Correlation[]
  /** The rows of other tables each of its result rows needs. */
  joins: Join[]
  /** The hidden columns listing its `column` values for the joins of other tables (`Join.seed`). */
  seeds: { column: Column; seed: number }[]
}

/** In a subquery that only fills columns of the outer rows (a relational include), tied to an outer row by
 *  `correlations`. */
type ChildAlias = AliasOf & { role: 'child'; correlations: Correlation[] }

/** The table of an `EXISTS` filtering the outer rows, tied to them by `correlation`; each result row carries how many
 *  rows it finds for it (`countHidden`). */
type ExistsAlias = AliasOf & { role: 'exists'; correlation: Correlation; countHidden: number }

/** The table of a `NOT EXISTS` filtering the outer rows, tied to them by `correlation`. */
type AntiAlias = AliasOf & { role: 'anti'; correlation: Correlation }

/** `column = partner.partnerColumn` holds on every result row, and the partner is an inner join or an `EXISTS`. */
type Join = {
  column: Column
  partnerColumn: Column
  /** A foreign key of the partner table references `column`: a row just inserted has no partner yet. */
  referenced: boolean
  /** For a `top` partner: the hidden column holding `partnerColumn`. */
  hidden: number | undefined
  /** For a `top` partner its routes filter: the hidden column listing, as a JSON array, the `partnerColumn` values of
   *  the rows they allow; more than `SEED_LIMIT` aren't kept. */
  seed: number | undefined
}

/** `column = parent.parentColumn`, with `hidden` the hidden column holding `parentColumn`. */
type Correlation = { column: Column; parentColumn: Column; hidden: number }

/** `column = value` or `column IN (values)`, or `column = ANY(operand)`: a row whose value isn't listed can't be part of
 *  the result. `derived`: from another table's route, through a join. */
type Route =
  | { kind: 'values'; column: Column; values: ValueSource[]; derived: boolean }
  | { kind: 'anyOf'; column: Column; anyOf: number; derived: boolean }

/** A `LIMIT` or `OFFSET`: a parameter, a constant, or an expression. */
type Bound = { kind: 'param'; index: number } | { kind: 'const'; text: string } | { kind: 'unknown' }

type SortKey = { column: Column; alias: Alias; descending: boolean; nullsFirst: boolean; hidden: number }

/** What the scopes of a `SELECT` tell, before `instrument()` bounds it by its result. */
type ScopedRead = {
  select: Node
  /** The statement's text, when it is the whole text sent. */
  text: string | undefined
  catalog: Catalog
  aliases: Scoped[]
  alsoReads: TableSet
  operands: Operands
  /** A read returning rows of its tables; `undefined` for any other. */
  rows:
    | {
        sort: ScopedSortKey[] | undefined
        /** A `SELECT DISTINCT`'s columns. */
        distinct: Column[] | undefined
        limit: Bound | undefined
        offset: Bound | undefined
      }
    | undefined
  /** The one table a plain `SELECT` reads, without subqueries or functions in its `FROM` (`TallyContext.tableOf()`). */
  tableOf: (select: Node) => Scoped | undefined
  /** The column of that table `ref` names. */
  columnOf: (select: Node, ref: Node) => Column | undefined
}

type ScopedSortKey = { column: Column; alias: Scoped; descending: boolean; nullsFirst: boolean }

/** A table occurrence as the scopes find it: its role may change until the whole statement is analyzed. */
type Scoped = Omit<AliasOf, 'referenced'> & {
  referenced: Set<string> | 'all'
  role: Alias['role']
  /** For `child` and `exists` (one): the outer rows it is tied to. */
  correlations: ScopedCorrelation[]
  /** For `top`: as `TopAlias`. */
  partners: ScopedCorrelation[]
  joins: ScopedJoin[]
  /** For `exists`: the query counting the rows it finds for an outer row. */
  countQuery?: string
}

type ScopedJoin = { column: Column; partner: Scoped; partnerColumn: Column; referenced: boolean }

type ScopedCorrelation = { column: Column; parent: Scoped; parentColumn: Column }

type Scope = {
  parent: Scope | undefined
  aliases: Map<string, Scoped>
  /** Names in `FROM` that aren't tables: subqueries, functions, CTEs. Their columns are unknown here. */
  opaque: Set<string>
  /** Subqueries in `FROM` listing columns of one table they filter (`pullUp()`), by name. */
  lineages: Map<string, Lineage>
  ctes: Set<string>
  outputOnly: boolean
  /** Equalities tying an alias of this scope to another, of this scope or an outer one. */
  edges: Edge[]
}

/** A subquery's rows as rows of the one table it reads, `alias`: `columns` are the table's columns by the names the
 *  subquery gives them. */
type Lineage = { alias: Scoped; columns: Map<string, Column> }

/** `alias.column = other.otherColumn` holds on every row of `alias` that can be part of the result. */
type Edge = { alias: Scoped; column: Column; other: Scoped; otherColumn: Column }

type Analysis = {
  catalog: Catalog
  /** The `search_path` of the session sending the statement; `undefined` when unknown. */
  searchPath: readonly string[] | undefined
  aliases: Scoped[]
  alsoReads: Set<string> | 'all'
  /** The statement's text, when it is the whole text sent. */
  text: string | undefined
  /** The scope of each plain `SELECT` analyzed. */
  scopes: Map<Node, Scope>
  operands: Operands
}

/** `text`: the statement's text, when it is the whole text sent. */
function analyzeRead(
  select: Node,
  { catalog, searchPath, text }: { catalog: Catalog; searchPath: readonly string[] | undefined; text?: string },
): ScopedRead {
  const analysis: Analysis = {
    catalog,
    searchPath,
    aliases: [],
    alsoReads: new Set(),
    text,
    scopes: new Map(),
    operands: new Operands(catalog),
  }
  const top = analyzeSelect(select, undefined, analysis, { top: true, outputOnly: false })
  const returnsRows = top && isRowsRead(select, catalog)
  const distinct = returnsRows && select.distinctClause ? distinctColumns(select, top, analysis) : undefined
  const rows = returnsRows && (!select.distinctClause || distinct) ? top : undefined
  if (!rows) for (const alias of analysis.aliases) alias.role = 'other'
  const tableOf = (select: Node) => {
    const scope = analysis.scopes.get(select)
    const [item, ...more] = (select.fromClause ?? []) as Node[]
    if (!scope || scope.opaque.size > 0 || scope.aliases.size !== 1 || !item?.RangeVar || more.length > 0)
      return undefined
    return [...scope.aliases.values()][0]
  }
  return {
    select,
    text,
    catalog,
    aliases: analysis.aliases,
    alsoReads: analysis.alsoReads,
    operands: analysis.operands,
    rows: rows && {
      sort: sortKeys(select, rows),
      distinct,
      limit: limitValue(select.limitCount),
      offset: limitValue(select.limitOffset),
    },
    tableOf,
    columnOf: (select, ref) => {
      const alias = tableOf(select)
      const found = alias && resolveColumn(ref, analysis.scopes.get(select)!)
      return alias && found?.alias === alias ? found.column : undefined
    },
  }
}

/** The columns of a plain `SELECT DISTINCT` listing only columns of its one table. */
function distinctColumns(select: Node, top: Scope, analysis: Analysis): Column[] | undefined {
  const [alias] = analysis.aliases
  if (analysis.aliases.length !== 1 || top.aliases.get(alias!.name) !== alias || top.opaque.size > 0) return
  if (Object.keys(select.distinctClause[0]).length > 0) return
  const columns: Column[] = []
  for (const target of select.targetList as Node[]) {
    const ref = target.ResTarget.val
    if (!ref.ColumnRef) return undefined
    if (ref.ColumnRef.fields.at(-1).A_Star) {
      columns.push(...alias!.table.columns)
      continue
    }
    const found = resolveColumn(ref, top)
    if (found?.alias !== alias) return undefined
    columns.push(found!.column)
  }
  return columns
}

// ── Scopes ──

/** Returns the scope of a plain `SELECT … FROM`, `undefined` for a set operation or `VALUES`. */
function analyzeSelect(
  stmt: Node,
  parent: Scope | undefined,
  analysis: Analysis,
  flags: { top: boolean; outputOnly: boolean },
): Scope | undefined {
  const scope: Scope = {
    parent,
    aliases: new Map(),
    opaque: new Set(),
    lineages: new Map(),
    ctes: new Set(),
    outputOnly: flags.outputOnly,
    edges: [],
  }
  // A set operation's `WITH` is its sides' too.
  for (const cte of (stmt.withClause?.ctes ?? []) as Node[]) {
    const query = cte.CommonTableExpr.ctequery
    if (query.SelectStmt)
      analyzeSelect(query.SelectStmt, parent, analysis, { top: false, outputOnly: flags.outputOnly })
    else readsEverything(analysis)
    scope.ctes.add(cte.CommonTableExpr.ctename)
  }
  if (stmt.op && stmt.op !== 'SETOP_NONE') {
    // spellcheck-ignore: `larg` and `rarg` are the parse tree's names
    analyzeSelect(stmt.larg, scope, analysis, { top: false, outputOnly: flags.outputOnly })
    analyzeSelect(stmt.rarg, scope, analysis, { top: false, outputOnly: flags.outputOnly })
    analyzeOrdering(stmt, scope, analysis, flags)
    return undefined
  }
  analysis.scopes.set(stmt, scope)
  const called = readsOfCalls(stmt, analysis.catalog)
  if (called === 'all') readsEverything(analysis)
  else
    for (const id of called) {
      if (analysis.alsoReads !== 'all') analysis.alsoReads.add(id)
      addAlsoReads(analysis.catalog.tables.get(id)!, analysis)
    }

  // This scope's own tables first: subqueries below derive their routes from them.
  const filters: Filter[] = []
  const subqueries: (() => void)[] = []
  for (const item of (stmt.fromClause ?? []) as Node[])
    addFromItem(item, false, scope, analysis, filters, subqueries, flags)
  for (const conjunct of splitAnd(stmt.whereClause)) filters.push({ conjunct })
  const edges = applyFilters(filters, scope, analysis.operands)
  scope.edges = edges

  const subFlags = { top: false, outputOnly: flags.outputOnly }
  for (const analyzeSubquery of subqueries) analyzeSubquery()
  for (const { conjunct, nullableOnly } of filters) {
    const sublink = conjunct.SubLink
    const negated = conjunct.BoolExpr?.boolop === 'NOT_EXPR' ? conjunct.BoolExpr.args[0].SubLink : undefined
    if (flags.top && !nullableOnly && sublink?.subLinkType === 'EXISTS_SUBLINK')
      analyzeExists(sublink, scope, analysis, subFlags)
    else if (flags.top && !nullableOnly && negated?.subLinkType === 'EXISTS_SUBLINK')
      analyzeExists(negated, scope, analysis, { ...subFlags, negated: true })
    else if (flags.top && !nullableOnly && isInSubquery(sublink)) analyzeIn(sublink, scope, analysis, subFlags)
    else analyzeSublinks(conjunct, scope, analysis, subFlags)
  }
  for (const target of (stmt.targetList ?? []) as Node[]) {
    analyzeSublinks(target, scope, analysis, { top: false, outputOnly: flags.top || flags.outputOnly })
    markReferenced(target, scope)
  }
  for (const clause of [stmt.groupClause, stmt.havingClause, stmt.distinctClause, stmt.windowClause]) {
    analyzeSublinks(clause, scope, analysis, subFlags)
    markReferenced(clause, scope)
  }
  analyzeOrdering(stmt, scope, analysis, flags)

  for (const { alias, column, other, otherColumn } of edges) {
    const correlation = { column, parent: other, parentColumn: otherColumn }
    if (flags.outputOnly && other.role === 'top') {
      alias.role = 'child'
      alias.correlations.push(correlation)
    }
    if (alias.role === 'top' && alias.nullable && other.role === 'top' && !other.nullable)
      alias.partners.push(correlation)
    if (alias.role === 'top' && !alias.nullable && other.role === 'top' && !other.nullable)
      alias.joins.push(joinOf(alias.table, column, other, otherColumn))
  }
  return scope
}

/** `EXISTS (SELECT … FROM child WHERE child.x = outer.y AND …)` in the outer `WHERE`: an outer row is in the result
 *  while the subquery finds rows for it, or for `NOT EXISTS` (`negated`) while it finds none. Needs one child table,
 *  tied to the outer rows by one equality only. */
function analyzeExists(
  sublink: Node,
  scope: Scope,
  analysis: Analysis,
  flags: { top: boolean; outputOnly: boolean; negated?: boolean },
): void {
  const subquery = sublink.subselect.SelectStmt
  const child = oneTableOf(subquery, analyzeSelect(subquery, scope, analysis, flags))
  if (!child) return
  const outer = child.sub.edges.filter((e) => e.alias === child.alias && e.other !== child.alias)
  if (outer.length !== 1 || outerReferences(subquery.whereClause, child.sub) !== 1) return
  // A row found takes its outer row out: nothing to count.
  if (flags.negated) {
    filters(outer[0]!, 'anti', scope)
    return
  }
  const text = analysis.text && analysis.catalog.dialect.parenthesizedAt(analysis.text, sublink.location)
  if (text) counted(outer[0]!, `(SELECT count(*) FROM ${text} AS "__live_e")`, scope)
}

/** `outer.y IN (SELECT child.x FROM child WHERE …)`, or `= ANY (…)`, in the outer `WHERE`: as `EXISTS (… AND child.x =
 *  outer.y)`, the subquery referencing no outer row. */
function analyzeIn(sublink: Node, scope: Scope, analysis: Analysis, flags: { top: boolean; outputOnly: boolean }) {
  markReferenced(sublink.testexpr, scope)
  const subquery = sublink.subselect.SelectStmt
  const child = oneTableOf(subquery, analyzeSelect(subquery, scope, analysis, flags))
  // Each listed value is one row of the table: no `DISTINCT` or `LIMIT` picks among them.
  if (!child || subquery.distinctClause || subquery.limitCount || subquery.limitOffset) return
  const [target, ...more] = subquery.targetList as Node[]
  const listed = target!.ResTarget.val.ColumnRef ? resolveColumn(target!.ResTarget.val, child.sub) : undefined
  const outer = sublink.testexpr.ColumnRef ? resolveColumn(sublink.testexpr, scope) : undefined
  if (more.length > 0 || listed?.alias !== child.alias || !outer || outerReferences(subquery, child.sub) !== 0) return
  if (!compareAlike(outer.column, listed.column)) return
  const text = analysis.text && analysis.catalog.dialect.parenthesizedAt(analysis.text, sublink.location)
  if (!text) return
  // The subquery's column is named as Postgres and SQLite name a column reference's.
  const name = quote(target!.ResTarget.name ?? listed.column.name)
  const value = `${quote(outer.alias.name)}.${quote(outer.column.name)}`
  const edge = { alias: child.alias, column: listed.column, other: outer.alias, otherColumn: outer.column }
  if (counted(edge, `(SELECT count(*) FROM ${text} AS "__live_e" WHERE ${value} = "__live_e".${name})`, scope))
    deriveRoutes([edge])
}

/** The one table of a subquery of `sub`'s scope, from a plain `FROM` of it. */
function oneTableOf(subquery: Node, sub: Scope | undefined): { alias: Scoped; sub: Scope } | undefined {
  if (!sub || sub.aliases.size !== 1 || sub.opaque.size > 0 || sub.lineages.size > 0) return
  if (subquery.groupClause || subquery.havingClause) return
  // A sample (`TABLESAMPLE`) may keep other rows when the count runs it again.
  if (!subquery.fromClause[0].RangeVar) return
  return { alias: [...sub.aliases.values()][0]!, sub }
}

/** The subquery's table `edge.alias` filters the outer rows of `edge.other` by how many of its rows `countQuery` finds
 *  for each, when they are rows of the read's result. */
function counted(edge: Edge, countQuery: string, scope: Scope): boolean {
  if (!filters(edge, 'exists', scope)) return false
  edge.alias.countQuery = countQuery
  edge.other.joins.push(joinOf(edge.other.table, edge.otherColumn, edge.alias, edge.column))
  return true
}

/** The subquery's table `edge.alias` filters the outer rows of `edge.other` as `role` says, when they are rows of the
 *  read's result. */
function filters(edge: Edge, role: 'exists' | 'anti', scope: Scope): boolean {
  const { alias: child, column, other, otherColumn } = edge
  if (scope.aliases.get(other.name) !== other || other.role !== 'top' || other.nullable) return false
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

/** `table`'s `column` joined to `partnerColumn` of `partner`. */
function joinOf(table: Table, column: Column, partner: Scoped, partnerColumn: Column): ScopedJoin {
  const referenced = partner.table.references.some(
    (key) => key.parent === table.id && key.column === partnerColumn.name && key.parentColumn === column.name,
  )
  return { column, partner, partnerColumn, referenced }
}

/** How many column references in `node` don't belong to `scope`'s own tables; `Infinity` when one can't be told. */
function outerReferences(node: unknown, scope: Scope): number {
  let count = 0
  walk(node, (key, value) => {
    if (key === 'SubLink') count = Infinity
    if (key !== 'ColumnRef') return
    const found = resolveColumn({ ColumnRef: value }, scope)
    if (!found) count = Infinity
    else if (scope.aliases.get(found.alias.name) !== found.alias) count++
  })
  return count
}

type Filter = { conjunct: Node; nullableOnly?: Scoped[] }

/** Compiles each alias's own conditions and routes; returns the equalities tying an alias to another. */
function applyFilters(filters: Filter[], scope: Scope, operands: Operands): Edge[] {
  const edges: Edge[] = []
  const ownFilters = new Map<Scoped, Node[]>()
  for (const { conjunct, nullableOnly } of filters) {
    markReferenced(conjunct, scope)
    if (hasSublink(conjunct)) continue
    const own = (alias: Scoped) => ownAliases(scope).includes(alias) && appliesTo(alias, nullableOnly)
    const equalities = equalityEdges(conjunct, scope)
    for (const edge of equalities) if (own(edge.alias)) edges.push(edge)
    // An equality of two tables' columns is their join. Any other conjunct tests each of its tables' rows as true for
    // some values of the other tables' columns: `(a.x = 1 AND b.y = 2) OR a.x = 3` holds only for `a.x` 1 or 3.
    if (equalities.length > 0) continue
    for (const alias of aliasesOf(conjunct, scope))
      if (own(alias)) ownFilters.set(alias, [...(ownFilters.get(alias) ?? []), conjunct])
  }
  for (const alias of ownAliases(scope)) {
    const conjuncts = ownFilters.get(alias) ?? []
    const resolve = (ref: Node) => {
      const found = resolveColumn(ref, scope)
      return found?.alias === alias ? found.column : undefined
    }
    const conditions = conjuncts.map((c) => compileCondition(c, resolve, operands))
    // A pulled up subquery's table already has the subquery's own conditions.
    alias.condition = allOf(scope.aliases.get(alias.name) === alias ? conditions : [alias.condition, ...conditions])
    alias.routes = [...alias.routes, ...conjuncts.flatMap((c) => routeOf(c, resolve, operands) ?? [])]
  }
  deriveRoutes(edges)
  return edges
}

function addFromItem(
  item: Node,
  nullable: boolean,
  scope: Scope,
  analysis: Analysis,
  filters: Filter[],
  subqueries: (() => void)[],
  flags: { top: boolean; outputOnly: boolean },
): Scoped[] {
  if (item.RangeVar) {
    const rv = item.RangeVar as RangeVar
    const name = rv.alias?.aliasname ?? rv.relname
    if (!rv.schemaname && isCte(rv.relname, scope)) {
      scope.opaque.add(name)
      return []
    }
    const table = analysis.catalog.find(rv, analysis.searchPath)
    if (!table) {
      readsAny(analysis.catalog.named(rv, analysis.searchPath), analysis)
      scope.opaque.add(name)
      return []
    }
    const subFlags = { top: false, outputOnly: flags.outputOnly }
    const view =
      table.definition && filtersOneTable(table.definition) && pullUp(table.definition, undefined, analysis, subFlags)
    if (view) {
      // Read for the functions its definition calls: whether they're volatile or write (`Table.volatile`, `writes`).
      if (analysis.alsoReads !== 'all') analysis.alsoReads.add(table.id)
      view.alias.nullable = nullable
      scope.lineages.set(name, view)
      return [view.alias]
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
  if (item.JoinExpr) {
    const join = item.JoinExpr
    const type = join.jointype as string
    const leftNullable = nullable || type === 'JOIN_RIGHT' || type === 'JOIN_FULL'
    // spellcheck-ignore: `larg` is the parse tree's name
    const left = addFromItem(join.larg, leftNullable, scope, analysis, filters, subqueries, flags)
    const rightNullable = nullable || type === 'JOIN_LEFT' || type === 'JOIN_FULL'
    const right = addFromItem(join.rarg, rightNullable, scope, analysis, filters, subqueries, flags)
    // An `ON` condition decides which rows of the null-extended side join; the other side's rows appear anyway.
    const filtered =
      type === 'JOIN_INNER' ? undefined : type === 'JOIN_LEFT' ? right : type === 'JOIN_RIGHT' ? left : []
    for (const conjunct of splitAnd(join.quals)) filters.push({ conjunct, nullableOnly: filtered })
    for (const column of names(join.usingClause)) {
      const conjunct = usingEquality(column, left, right)
      if (conjunct) filters.push({ conjunct, nullableOnly: filtered })
    }
    return [...left, ...right]
  }
  if (item.RangeSubselect) {
    const sub = item.RangeSubselect
    if (!sub.lateral && sub.alias && !sub.alias.colnames && filtersOneTable(sub.subquery.SelectStmt)) {
      const subFlags = { top: false, outputOnly: flags.outputOnly }
      const lineage = pullUp(sub.subquery.SelectStmt, scope.parent, analysis, subFlags)
      if (!lineage) {
        scope.opaque.add(sub.alias.aliasname)
        return []
      }
      lineage.alias.nullable = nullable
      scope.lineages.set(sub.alias.aliasname, lineage)
      return [lineage.alias]
    }
    const lateralOutput = sub.lateral && nullable && (flags.top || flags.outputOnly)
    const subFlags = { top: false, outputOnly: flags.outputOnly || lateralOutput }
    subqueries.push(() =>
      analyzeSelect(sub.subquery.SelectStmt, sub.lateral ? scope : scope.parent, analysis, subFlags),
    )
    if (sub.alias) scope.opaque.add(sub.alias.aliasname)
    return []
  }
  if (item.RangeTableSample) {
    const { relation, args, repeatable } = item.RangeTableSample
    subqueries.push(() =>
      analyzeSublinks([args, repeatable], scope, analysis, { top: false, outputOnly: flags.outputOnly }),
    )
    // Which rows a sample keeps can't be told from the rows: any matching row may change the result.
    return addFromItem(relation, nullable, scope, analysis, filters, subqueries, { ...flags, top: false })
  }
  if (item.RangeFunction) {
    const { functions, alias } = item.RangeFunction
    // Its arguments may read the columns of the tables before it (`json_each(t.tags)`), and subqueries.
    subqueries.push(() => {
      analyzeSublinks(functions, scope, analysis, { top: false, outputOnly: flags.outputOnly })
      markReferenced(functions, scope)
    })
    if (alias) scope.opaque.add(alias.aliasname)
    return []
  }
  readsEverything(analysis)
  return []
}

/** Whether a `SELECT` only filters one table's rows and lists its columns: `SELECT a, b AS c FROM t WHERE …`. A
 *  subquery or a view of one is read as its table (`pullUp()`). */
function filtersOneTable(select: Node): boolean {
  if ((select.op && select.op !== 'SETOP_NONE') || select.withClause || select.valuesLists) return false
  if (select.groupClause || select.havingClause || select.distinctClause || select.windowClause) return false
  if (select.limitCount || select.limitOffset || select.fromClause?.length !== 1 || !select.fromClause[0].RangeVar)
    return false
  return (select.targetList as Node[]).every((target) => target.ResTarget.val.ColumnRef)
}

/** A subquery of `filtersOneTable()`, analyzed in `parent`: its rows are rows of its table, so a condition on its
 *  columns is one on the table's. `undefined` when it names no one table, or two columns alike. */
function pullUp(
  select: Node,
  parent: Scope | undefined,
  analysis: Analysis,
  flags: { top: boolean; outputOnly: boolean },
): Lineage | undefined {
  const scope = analyzeSelect(select, parent, analysis, flags)!
  // Its table, or a view or subquery it reads in turn.
  const [alias, ...more] = ownAliases(scope)
  if (!alias || more.length > 0 || scope.opaque.size > 0) return undefined
  const [lineage] = scope.lineages.values()
  const all = lineage ? [...lineage.columns] : alias.table.columns.map((column) => [column.name, column] as const)
  const columns = new Map<string, Column>()
  for (const target of select.targetList as Node[]) {
    const { name, val } = target.ResTarget
    const listed = names(val.ColumnRef.fields).at(-1)!
    const found = listed === '*' ? undefined : resolveColumn(val, scope)
    if (listed !== '*' && found?.alias !== alias) return undefined
    for (const [as, column] of found ? [[(name as string | undefined) ?? listed, found.column] as const] : all) {
      if (columns.has(as)) return undefined
      columns.set(as, column)
    }
  }
  return { alias, columns }
}

function analyzeOrdering(stmt: Node, scope: Scope, analysis: Analysis, flags: { outputOnly: boolean }) {
  for (const clause of [stmt.sortClause, stmt.limitCount, stmt.limitOffset]) {
    analyzeSublinks(clause, scope, analysis, { top: false, outputOnly: flags.outputOnly })
    markReferenced(clause, scope)
  }
}

function analyzeSublinks(
  node: unknown,
  scope: Scope,
  analysis: Analysis,
  flags: { top: boolean; outputOnly: boolean },
) {
  walk(node, (key, value) => {
    if (key !== 'SubLink') return true
    analyzeSelect(value.subselect.SelectStmt, scope, analysis, flags)
    if (value.testexpr) markReferenced(value.testexpr, scope)
    return false
  })
}

// ── Columns ──

function resolveColumn(ref: Node, scope: Scope): { alias: Scoped; column: Column } | undefined {
  const fields = names(ref.ColumnRef.fields)
  const name = fields.at(-1)!
  if (name === '*') return undefined
  if (fields.length >= 2) {
    const qualifier = fields.at(-2)!
    for (let s: Scope | undefined = scope; s; s = s.parent) {
      if (s.opaque.has(qualifier)) return undefined
      const alias = s.aliases.get(qualifier)
      const lineage = s.lineages.get(qualifier)
      const column = alias ? alias.table.column.get(name) : lineage?.columns.get(name)
      if (alias || lineage) return column && { alias: (alias ?? lineage!.alias)!, column }
    }
    return undefined
  }
  for (let s: Scope | undefined = scope; s; s = s.parent) {
    const candidates: { alias: Scoped; column: Column }[] = []
    for (const alias of s.aliases.values()) {
      const column = alias.table.column.get(name)
      if (column) candidates.push({ alias, column })
    }
    for (const { alias, columns } of s.lineages.values()) {
      const column = columns.get(name)
      if (column) candidates.push({ alias, column })
    }
    if (candidates.length === 1 && s.opaque.size === 0) return candidates[0]
    if (candidates.length > 0 || s.opaque.size > 0) return undefined
  }
  return undefined
}

/** Marks every column `node` uses on the aliases it may belong to; an unresolvable or whole-row reference marks
 *  them all. */
function markReferenced(node: unknown, scope: Scope): void {
  walk(node, (key, value) => {
    if (key === 'ColumnRef') markColumnRef(value, scope)
    return key !== 'SubLink'
  })
}

/** Marks the column a `ColumnRef` names on its alias; one it can't resolve, or a whole row, on every alias it may be
 *  of. */
function markColumnRef(columnRef: Node, scope: Scope): void {
  const found = resolveColumn({ ColumnRef: columnRef }, scope)
  if (found) {
    if (found.alias.referenced !== 'all') found.alias.referenced.add(found.column.name)
    return
  }
  const fields = names(columnRef.fields)
  const name = fields.at(-1)!
  for (let s: Scope | undefined = scope; s; s = s.parent) {
    for (const alias of s.aliases.values()) {
      const qualifierMatches = fields.length >= 2 ? fields.at(-2) === alias.name : true
      const wholeRow = fields.length === 1 && name === alias.name
      if (!qualifierMatches && !wholeRow) continue
      if (name === '*' || wholeRow) alias.referenced = 'all'
      else if (alias.referenced !== 'all' && alias.table.column.has(name)) alias.referenced.add(name)
    }
  }
}

/** The aliases whose columns `node` names, as far as its column references resolve. */
function aliasesOf(node: Node, scope: Scope): Set<Scoped> {
  const aliases = new Set<Scoped>()
  walk(node, (key, value) => {
    if (key !== 'ColumnRef') return
    const found = resolveColumn({ ColumnRef: value }, scope)
    if (found) aliases.add(found.alias)
  })
  return aliases
}

/** `a.x = b.y` as an edge from each side to the other. */
function equalityEdges(conjunct: Node, scope: Scope): Edge[] {
  const expr = conjunct.A_Expr
  if (!expr || expr.kind !== 'AEXPR_OP' || names(expr.name)[0] !== '=') return []
  if (!expr.lexpr.ColumnRef || !expr.rexpr.ColumnRef) return []
  const left = resolveColumn(expr.lexpr, scope)
  const right = resolveColumn(expr.rexpr, scope)
  if (!left || !right || left.alias === right.alias || !compareAlike(left.column, right.column)) return []
  return [
    { alias: left.alias, column: left.column, other: right.alias, otherColumn: right.column },
    { alias: right.alias, column: right.column, other: left.alias, otherColumn: left.column },
  ]
}

function usingEquality(column: string, left: Scoped[], right: Scoped[]): Node | undefined {
  const l = left.find((a) => a.table.column.has(column))
  const r = right.find((a) => a.table.column.has(column))
  if (!l || !r) return undefined
  const ref = (alias: string) => ({
    ColumnRef: { fields: [{ String: { sval: alias } }, { String: { sval: column } }] },
  })
  return { A_Expr: { kind: 'AEXPR_OP', name: [{ String: { sval: '=' } }], lexpr: ref(l.name), rexpr: ref(r.name) } }
}

// ── Routes ──

function routeOf(conjunct: Node, resolve: (ref: Node) => Column | undefined, operands: Operands): Route | undefined {
  const expr = conjunct.A_Expr
  if (!expr || names(expr.name)[0] !== '=' || !expr.lexpr.ColumnRef) return undefined
  const column = resolve(expr.lexpr)
  if (!column) return undefined
  // The operands the condition compares with: routes key the values Postgres gave them.
  const operand = (node: Node, form?: 'list') => (isOperand(node) ? operands.of(node, { as: column, form }) : undefined)
  if (expr.kind === 'AEXPR_OP') {
    const index = operand(expr.rexpr)
    return index === undefined
      ? undefined
      : { kind: 'values', column, values: [{ kind: 'operand', index }], derived: false }
  }
  const items =
    expr.kind === 'AEXPR_IN' ? expr.rexpr.List?.items : expr.kind === 'AEXPR_OP_ANY' && arrayItems(expr.rexpr)
  if (items) {
    const indexes = (items as Node[]).map((item) => operand(item))
    if (indexes.some((index) => index === undefined)) return undefined
    return {
      kind: 'values',
      column,
      values: indexes.map((index) => ({ kind: 'operand', index: index! })),
      derived: false,
    }
  }
  if (expr.kind === 'AEXPR_OP_ANY') {
    const index = operand(expr.rexpr, 'list')
    return index === undefined ? undefined : { kind: 'anyOf', column, anyOf: index, derived: false }
  }
  return undefined
}

/** `b.y = a.x` and `a.x = $1`: `b.y = $1` too. A `b` row with another value can only join `a` rows the result
 *  excludes. */
function deriveRoutes(edges: Edge[]): void {
  for (let changed = true; changed; ) {
    changed = false
    for (const { alias, column, other, otherColumn } of edges) {
      for (const route of other.routes) {
        if (route.column !== otherColumn || alias.routes.some((r) => r.column === column && sameValues(r, route)))
          continue
        alias.routes.push({ ...route, column, derived: true })
        if (route.kind === 'values') alias.condition = allOf([alias.condition, inListCondition(column, route.values)])
        changed = true
      }
    }
  }
}

function sameValues(a: Route, b: Route): boolean {
  return (
    JSON.stringify(a.kind === 'anyOf' ? a.anyOf : a.values) === JSON.stringify(b.kind === 'anyOf' ? b.anyOf : b.values)
  )
}

// ── Result keys ──

/** Whether a plain `SELECT` returns rows of its tables: it neither groups nor aggregates them, nor calls a window
 *  function. Any other read is a tally (`analyzeTally()`), or changed by any write to a matching row. */
function isRowsRead(select: Node, catalog: Pick<Catalog, 'aggregates'>): boolean {
  if (select.groupClause || select.havingClause || select.windowClause) return false
  let rows = true
  walk(select.targetList, (key, value) => {
    if (key === 'FuncCall' && (value.over || isAggregateCall(value, catalog.aggregates))) rows = false
    return key !== 'SubLink'
  })
  return rows
}

function limitValue(node: Node | undefined): Bound | undefined {
  if (!node || node.A_Const?.isnull) return undefined
  if (node.ParamRef) return { kind: 'param', index: node.ParamRef.number - 1 }
  if (node.A_Const?.ival) return { kind: 'const', text: String(node.A_Const.ival.ival ?? 0) }
  return { kind: 'unknown' }
}

function sortKeys(select: Node, scope: Scope): ScopedSortKey[] | undefined {
  // Without `ORDER BY` the database returns the rows in any order.
  if (!select.sortClause) return undefined
  const keys: ScopedSortKey[] = []
  for (const item of select.sortClause as Node[]) {
    const sortBy = item.SortBy
    const found = sortColumn(sortBy.node, select, scope)
    // A pulled up subquery's table can't be named in the select list.
    if (!found || sortBy.useOp || scope.aliases.get(found.alias.name) !== found.alias) return undefined
    const descending = sortBy.sortby_dir === 'SORTBY_DESC'
    const nullsFirst =
      sortBy.sortby_nulls === 'SORTBY_NULLS_DEFAULT' ? descending : sortBy.sortby_nulls === 'SORTBY_NULLS_FIRST'
    keys.push({ ...found, descending, nullsFirst })
  }
  return keys
}

function sortColumn(node: Node, select: Node, scope: Scope): { alias: Scoped; column: Column } | undefined {
  const targets = (select.targetList ?? []) as Node[]
  if (node.A_Const?.ival) {
    const target = targets[(node.A_Const.ival.ival ?? 0) - 1]?.ResTarget
    return target?.val.ColumnRef ? resolveColumn(target.val, scope) : undefined
  }
  if (!node.ColumnRef) return undefined
  const fields = names(node.ColumnRef.fields)
  if (fields.length === 1) {
    const target = targets.find((t) => t.ResTarget.name === fields[0])?.ResTarget
    if (target) return target.val.ColumnRef ? resolveColumn(target.val, scope) : undefined
  }
  return resolveColumn(node, scope)
}

// ── Helpers ──

function hasSublink(node: Node): boolean {
  let found = false
  walk(node, (key) => {
    if (key === 'SubLink') found = true
  })
  return found
}

/** The tables of `scope`'s own `FROM`, those of the subqueries it pulls up included. */
function ownAliases(scope: Scope): Scoped[] {
  return [...scope.aliases.values(), ...[...scope.lineages.values()].map((lineage) => lineage.alias)]
}

function appliesTo(alias: Scoped, nullableOnly: Scoped[] | undefined): boolean {
  return nullableOnly ? nullableOnly.includes(alias) : !alias.nullable
}

function isCte(name: string, scope: Scope): boolean {
  for (let s: Scope | undefined = scope; s; s = s.parent) if (s.ctes.has(name)) return true
  return false
}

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
    if (analysis.alsoReads !== 'all') analysis.alsoReads.add(table.id)
    addAlsoReads(table, analysis)
  }
}

function readsEverything(analysis: Analysis): void {
  analysis.alsoReads = 'all'
}
