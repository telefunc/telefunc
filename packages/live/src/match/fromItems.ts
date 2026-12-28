export { addFromItem, filtersOneTable }
export type { FromItems, Flags, SelectFlags }

// The tables a `FROM` adds to its scope, and what its joins and subqueries add besides.

import type { Column, Table } from '../core/catalog.js'
import { namesOf, splitAnd, unqualifiedName, type Node, type RangeVar } from '../core/tree.js'
import { assert } from '../util/assert.js'
import { addAlsoReads, readsAny, readsEverything, readsTable } from './alsoReads.js'
import { columnOf, referencesAll } from './columns.js'
import { ANY_ROW, EVERY_ROW, type Condition } from './condition.js'
import { usingEquality, type Filter } from './filters.js'
import {
  extendedSides,
  mayUse,
  pageOrder,
  pastJoins,
  refusesNulls,
  testedItems,
  type ExtendedSide,
  type JoinSide,
  type OuterJoin,
} from './outerJoins.js'
import type { Analysis, Scope, Scoped } from './readShape.js'
import { rowSecurityCondition } from './rowSecurity.js'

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
  /** The items a join added so far null-extends. */
  extended: Set<string>
  /** Those of them another outer join's `ON` tests, as a `WHERE` would (`testedByOn()`). */
  tested: Set<string>
  subqueries: (() => void)[]
  flags: Flags
  /** Analyzes a subquery of an item, in the scope around it. */
  analyzeSelect(select: Node, parent: Scope | undefined, analysis: Analysis, flags: SelectFlags): Scope | undefined
  /** Analyzes an item's arguments. */
  analyzeExpression(node: unknown, scope: Scope, analysis: Analysis, flags: { outputOnly: boolean }): void
}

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
  const { scope, analysis } = from
  const name = rv.alias?.aliasname ?? rv.relname
  const cte = !rv.schemaname && cteNamed(rv.relname, scope)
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
  // SQLite doesn't tell the columns of every view: any name in the statement may be one of them.
  if (table.columns.length === 0) {
    readsAny([table], analysis)
    scope.opaque.add(name)
    return []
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
    // `addAlias()` makes it `top` when its rows are the result's.
    role: 'other',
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
  const extendsLeft = type === 'JOIN_RIGHT' || type === 'JOIN_FULL'
  const extendsRight = type === 'JOIN_LEFT' || type === 'JOIN_FULL'
  // spellcheck-ignore: `larg` is the parse tree's name
  const left = addSide(join.larg, nullable || extendsLeft, from)
  const right = addSide(join.rarg, nullable || extendsRight, from)
  const conditions = joinConditions(join, left.aliases, right.aliases, scope.opaque.size === unlisted)
  from.extendedSides.push(...extendedSides({ type, nullable, on: conditions }, left, right, from))
  const filtered = filteredByOn(type, nullable, left.aliases, right.aliases)
  const mayBeOut = namesMayBeOut(type, nullable, left, right)
  const on: Filter[] = []
  for (const conjunct of conditions) {
    const tested = testedByOn(conjunct, mayBeOut, from)
    for (const name of tested) from.tested.add(name)
    if (conjunct) on.push({ conjunct, nullableOnly: filtered?.filter((alias) => !tested.has(alias.name)) })
  }
  from.filters.push(...on)
  if (extendsLeft) for (const name of left.names) from.extended.add(name)
  if (extendsRight) for (const name of right.names) from.extended.add(name)
  const [side, ...more] = filtered ?? []
  if (side && more.length === 0 && !nullable) from.outerJoins.push({ side, on })
  return [...left.aliases, ...right.aliases]
}

/** The tables whose rows a join's `ON` filters: those of the null-extended side, as the other side's rows appear
 *  anyway. `undefined`: every one, as a `WHERE` does. */
function filteredByOn(type: string, nullable: boolean, left: Scoped[], right: Scoped[]): Scoped[] | undefined {
  if (type === 'JOIN_LEFT') return right
  if (type === 'JOIN_RIGHT') return left
  if (type !== 'JOIN_INNER') return []
  if (nullable) return [...left, ...right]
  return undefined
}

/** The items of an outer join whose rows its `ON` may keep out of the result: those of the null-extended side, and of
 *  both when the join is itself on such a side. */
function namesMayBeOut(type: string, nullable: boolean, left: JoinSide, right: JoinSide): string[] {
  if (nullable) return [...left.names, ...right.names]
  if (type === 'JOIN_LEFT') return right.names
  if (type === 'JOIN_RIGHT') return left.names
  return []
}

/** The items of `names` that a join inside theirs null-extends and `conjunct` tests: when it may be true for their
 *  `NULL`s, a row it refuses still matters, as the rows it attaches to may pass without it. */
function testedByOn(conjunct: Node | undefined, names: string[], from: FromItems): Set<string> {
  const { scope, analysis, extended } = from
  const tests = (name: string) => {
    if (!extended.has(name) || !mayUse([conjunct], name, scope)) return false
    const alias = scope.aliases.get(name)
    return !conjunct || !alias || !refusesNulls(conjunct, alias, scope, analysis.operands)
  }
  return new Set(names.filter(tests))
}

/** Adds a side of a join to the scope: its tables, and the names it adds. */
function addSide(item: Node, nullable: boolean, from: FromItems): JoinSide & { aliases: Scoped[] } {
  const before = new Set(namesIn(from.scope))
  const aliases = addFromItem(item, nullable, from)
  return { item, aliases, names: namesIn(from.scope).filter((name) => !before.has(name)) }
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

/** A subquery in `FROM`: read as its table when it only filters one, else analyzed once the scope's own tables are
 *  known, its columns unknown here. */
function addSubselect(sub: Node, nullable: boolean, from: FromItems): Scoped[] {
  const { scope, analysis, subqueries, flags, analyzeSelect } = from
  if (!sub.lateral && sub.alias && filtersOneTable(sub.subquery.SelectStmt))
    return addPulledUp(sub.subquery.SelectStmt, scope.parent, sub.alias, nullable, from)
  subqueries.push(() => {
    const outputOnly = flags.outputOnly || (sub.lateral && nullable && flags.top && onlyFills(sub, from))
    let around = scope.parent
    if (sub.lateral) around = scope
    analyzeSelect(sub.subquery.SelectStmt, around, analysis, { top: false, outputOnly })
  })
  if (sub.alias) scope.opaque.add(sub.alias.aliasname)
  return []
}

/** Whether a null-extended `LATERAL` subquery of the outer `FROM` only fills columns of the outer rows: nothing past
 *  the joins tests its columns, and before an `OFFSET` it joins each outer row to one row at most. */
function onlyFills(sub: Node, from: FromItems): boolean {
  const { select, scope } = from
  const name = sub.alias?.aliasname
  const tests = [...pastJoins(from.filters), ...pageOrder(select, scope)]
  if (mayUse(tests, name, scope) || testedItems(tests, from).has(name)) return false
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
    const named = columnsOfTarget(ResTarget, alias, scope)
    if (!named) return undefined
    for (const [as, each] of named) {
      if (columns.has(as)) return undefined
      columns.set(as, each)
    }
  }
  return columns
}

/** The columns of `alias` an item of the select list lists, by name; `undefined` for another table's. */
function columnsOfTarget(
  { name, val }: { name?: string; val: Node },
  alias: Scoped,
  scope: Scope,
): Iterable<[string, Column]> | undefined {
  const listed = unqualifiedName(val.ColumnRef.fields)
  if (listed === '*') return alias.columns
  const column = columnOf(alias, val, scope)
  return column && [[name ?? listed, column]]
}

/** The `WITH` query `name` means in `scope`, and the scope around it. */
function cteNamed(name: string, scope: Scope): { select?: Node | undefined; around: Scope | undefined } | undefined {
  for (let s: Scope | undefined = scope; s; s = s.parent)
    if (s.cte?.name === name) return { select: s.cte.select, around: s.parent }
  return undefined
}
