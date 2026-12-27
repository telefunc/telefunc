export { resolveColumn, aliasesOf, sqlOf, sortExpressions, markReferenced, referencesAll, ownAliases, usingEquality }
export { applyFilters, deriveRoutes }
export type { Filter }

import { getOrCreate } from 'telefunc/__internal'
import type { Column } from '../core/catalog.js'
import { comparison, names, quote, unqualifiedName, walk, type Node } from '../core/tree.js'
import { compareAlike } from '../core/types.js'
import { allOf, arrayItems, compileCondition, inListCondition } from './condition.js'
import { isOperand, type Operands } from './operands.js'
import type { Edge, Route, Scope, Scoped } from './readShape.js'

/** A conjunct of a scope's `WHERE`, or of a join's `ON` or `USING`, which filters only `nullableOnly`'s rows. */
type Filter = { conjunct: Node; nullableOnly?: Scoped[] }

/** The columns a table has without declaring them: Postgres's system columns, and SQLite's names of the rowid. No row
 *  of a change holds them. */
const SYSTEM_COLUMNS = new Set(['tableoid', 'xmin', 'cmin', 'xmax', 'cmax', 'ctid', 'rowid', '_rowid_', 'oid'])

// ── Columns ──

/** The alias and column `ref` names, in `scope` or the nearest scope around it; `undefined` for `*`, or when which
 *  column it names can't be told (of a subquery or function in `FROM`, of either of two tables). */
function resolveColumn(ref: Node, scope: Scope): { alias: Scoped; column: Column } | undefined {
  const name = unqualifiedName(ref.ColumnRef.fields)
  if (name === '*') return undefined
  const qualifier = names(ref.ColumnRef.fields).at(-2)
  return qualifier === undefined ? unqualifiedColumn(name, scope) : qualifiedColumn(qualifier, name, scope)
}

/** `qualifier.name`: the column of the nearest alias, or pulled up subquery, named `qualifier`. */
function qualifiedColumn(qualifier: string, name: string, scope: Scope): { alias: Scoped; column: Column } | undefined {
  for (let s: Scope | undefined = scope; s; s = s.parent) {
    if (s.opaque.has(qualifier)) return undefined
    const alias = s.aliases.get(qualifier)
    if (alias) {
      const column = alias.table.column.get(name)
      return column && { alias, column }
    }
    const lineage = s.lineages.get(qualifier)
    if (lineage) {
      const column = lineage.columns.get(name)
      return column && { alias: lineage.alias, column }
    }
  }
  return undefined
}

/** `name`: the column of the one table of the nearest scope having a column so named. */
function unqualifiedColumn(name: string, scope: Scope): { alias: Scoped; column: Column } | undefined {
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

/** The expression each `ORDER BY` item of `select`, analyzed in `scope`, sorts by: the select list's item it names by
 *  position or by name, else itself; `undefined` when its position can't be told. */
function sortExpressions(select: Node, scope: Scope): (Node | undefined)[] {
  const targets = (select.targetList ?? []) as Node[]
  return ((select.sortClause ?? []) as Node[]).map(({ SortBy: { node } }) => {
    if (node.A_Const?.ival) {
      const listed = targets.slice(0, node.A_Const.ival.ival ?? 0)
      // A `*` lists as many columns as its table has: the position counts them.
      if (listed.some((t) => t.ResTarget.val.ColumnRef?.fields.at(-1).A_Star)) return undefined
      return listed.at(-1)?.ResTarget.val
    }
    const [name, ...more] = node.ColumnRef ? names(node.ColumnRef.fields) : []
    // A qualified name is a column of the input; an unqualified one names an item of the select list first.
    return name !== undefined && more.length === 0 ? sortedByName(targets, name, node, scope) : node
  })
}

/** The expression an `ORDER BY name` sorts by: the select list's item named so, else the input column `node`;
 *  `undefined` when that can't be told. */
function sortedByName(targets: Node[], name: string, node: Node, scope: Scope): Node | undefined {
  // SQLite sorts by the first item `AS` names so or a `*` lists, ahead of a column listed without `AS`, and a `*`
  // lists the input's column; Postgres fails the query when two items of the name differ.
  const wildcard = targets.findIndex((t) => wildcardMayList(t.ResTarget.val, name, scope))
  const labeledAt = targets.findIndex((t) => t.ResTarget.name === name)
  if (wildcard !== -1 && (labeledAt === -1 || wildcard < labeledAt)) return node
  // Two items of one name fail the query, unless they're the same expression.
  const [labeled, ...alsoLabeled] = targets.filter((t) => t.ResTarget.name === name)
  if (labeled) return alsoLabeled.length === 0 ? labeled.ResTarget.val : undefined
  const unlabeled = targets.filter((t) => !t.ResTarget.name).map((t) => t.ResTarget.val as Node)
  if (unlabeled.some((val) => !implicitName(val))) return undefined
  const named = unlabeled.filter((val) => implicitName(val) === name)
  return named.length > 1 ? undefined : (named[0] ?? node)
}

/** Whether the item `val` of the select list of `scope` is a `*` or a `t.*` that may list a column named `name`: one of
 *  its tables has one, or a subquery or function in its `FROM` may. */
function wildcardMayList(val: Node, name: string, scope: Scope): boolean {
  const fields = val.ColumnRef ? names(val.ColumnRef.fields) : []
  if (fields.at(-1) !== '*') return false
  const qualifier = fields.at(-2)
  const listed = (each: string) => qualifier === undefined || each === qualifier
  if ([...scope.opaque].some(listed)) return true
  if ([...scope.aliases].some(([each, alias]) => listed(each) && alias.table.column.has(name))) return true
  return [...scope.lineages].some(([each, lineage]) => listed(each) && lineage.columns.has(name))
}

/** The name Postgres gives an item of the select list without `AS`, when it's that of its column or function:
 *  `undefined` for the other forms, whose names it takes from what they hold (`min` for `(select min(v) …)`). */
function implicitName(node: Node): string | undefined {
  if (node.ColumnRef) return names(node.ColumnRef.fields).at(-1)
  if (node.FuncCall) return names(node.FuncCall.funcname).at(-1)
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
    found.alias.referenced.add(found.column.name)
    return
  }
  const fields = names(columnRef.fields)
  const name = unqualifiedName(columnRef.fields)
  for (let s: Scope | undefined = scope; s; s = s.parent) {
    for (const alias of s.aliases.values()) {
      const qualifierMatches = fields.length >= 2 ? fields.at(-2) === alias.name : true
      const wholeRow = fields.length === 1 && name === alias.name
      if (!qualifierMatches && !wholeRow) continue
      if (name === '*' || wholeRow) referencesAll(alias)
      else if (alias.table.column.has(name) || SYSTEM_COLUMNS.has(name)) alias.referenced.add(name)
    }
  }
}

function referencesAll(alias: Scoped): void {
  for (const column of alias.table.columns) alias.referenced.add(column.name)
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

/** The tables of `scope`'s own `FROM`, those of the subqueries it pulls up included. */
function ownAliases(scope: Scope): Scoped[] {
  return [...scope.aliases.values(), ...[...scope.lineages.values()].map((lineage) => lineage.alias)]
}

/** `column` of `alias` as the statement can name it. */
function sqlOf({ name, listedAs }: Scoped, column: Column): string {
  return `${quote(name)}.${quote(listedAs?.get(column.name) ?? column.name)}`
}

// ── Joins ──

/** `a.x = b.y` as an edge from each side to the other. */
function equalityEdges(conjunct: Node, scope: Scope): Edge[] {
  const expr = conjunct.A_Expr
  if (expr?.kind !== 'AEXPR_OP' || names(expr.name)[0] !== '=') return []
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
  return comparison('AEXPR_OP', '=', ref(l.name), ref(r.name))
}

// ── Filters ──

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
    // One without columns (`WHERE false`) holds for every row, or for none.
    const tested = hasColumn(conjunct) ? aliasesOf(conjunct, scope) : ownAliases(scope)
    for (const alias of tested) if (own(alias)) getOrCreate(ownFilters, alias, () => []).push(conjunct)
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

function hasSublink(node: Node): boolean {
  return holds(node, 'SubLink')
}

function hasColumn(node: Node): boolean {
  return holds(node, 'ColumnRef')
}

/** Whether `node` is of `kind`, or holds one. */
function holds(node: Node, kind: string): boolean {
  let found = false
  walk(node, (key) => {
    if (key === kind) found = true
  })
  return found
}

function appliesTo(alias: Scoped, nullableOnly: Scoped[] | undefined): boolean {
  return nullableOnly ? nullableOnly.includes(alias) : !alias.nullable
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
  let items: Node[] | undefined
  if (expr.kind === 'AEXPR_IN') items = expr.rexpr.List?.items
  else if (expr.kind === 'AEXPR_OP_ANY') items = arrayItems(expr.rexpr)
  if (items) {
    const indexes = items.map((item) => operand(item)).filter((index) => index !== undefined)
    if (indexes.length < items.length) return undefined
    return { kind: 'values', column, values: indexes.map((index) => ({ kind: 'operand', index })), derived: false }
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
