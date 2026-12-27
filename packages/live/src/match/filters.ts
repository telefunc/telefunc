export { applyFilters, deriveRoutes, usingEquality }
export type { Filter }

import { getOrCreate } from 'telefunc/__internal'
import type { Column } from '../core/catalog.js'
import { comparison, namesOf, walk, type Node } from '../core/tree.js'
import { compareAlike } from '../core/types.js'
import { aliasesOf, columnOf, markReferenced, resolveColumn } from './columns.js'
import { allOf, arrayItems, compileCondition, inListCondition } from './condition.js'
import type { Operands } from './operands.js'
import type { Edge, Route, Scope, Scoped } from './readShape.js'

/** A conjunct of a scope's `WHERE`, or of a join's `ON` or `USING`, which filters only `nullableOnly`'s rows. */
type Filter = { conjunct: Node; nullableOnly?: Scoped[] | undefined }

// ── Joins ──

/** `a.x = b.y` as an edge from each side to the other. */
function equalityEdges(conjunct: Node, scope: Scope): Edge[] {
  const expr = conjunct.A_Expr
  if (expr?.kind !== 'AEXPR_OP' || namesOf(expr.name)[0] !== '=') return []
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
  const l = left.find((a) => a.columns.has(column))
  const r = right.find((a) => a.columns.has(column))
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
    const own = (alias: Scoped) => scope.aliases.get(alias.name) === alias && appliesTo(alias, nullableOnly)
    const equalities = equalityEdges(conjunct, scope)
    for (const edge of equalities) if (own(edge.alias)) edges.push(edge)
    // An equality of two tables' columns is their join. Any other conjunct tests each of its tables' rows as true for
    // some values of the other tables' columns: `(a.x = 1 AND b.y = 2) OR a.x = 3` holds only for `a.x` 1 or 3.
    if (equalities.length > 0) continue
    for (const alias of testedBy(conjunct, scope))
      if (own(alias)) getOrCreate(ownFilters, alias, () => []).push(conjunct)
  }
  for (const alias of scope.aliases.values()) {
    const conjuncts = ownFilters.get(alias) ?? []
    const resolve = (ref: Node) => columnOf(alias, ref, scope)
    const conditions = conjuncts.map((c) => compileCondition(c, resolve, operands))
    // A pulled up subquery's table already has the subquery's own.
    alias.condition = allOf([alias.condition, ...conditions])
    alias.routes = [...alias.routes, ...conjuncts.flatMap((c) => routeOf(c, resolve, operands) ?? [])]
  }
  deriveRoutes(edges)
  return edges
}

/** The tables whose rows `conjunct` tests. */
function testedBy(conjunct: Node, scope: Scope): Iterable<Scoped> {
  if (usesOwnColumns(conjunct)) return aliasesOf(conjunct, scope)
  // One without columns (`WHERE false`) holds for every row, or for none; a subquery may use any.
  return scope.aliases.values()
}

/** Whether `node` uses columns, and no subquery. */
function usesOwnColumns(node: Node): boolean {
  let columns = false
  let subqueries = false
  walk(node, (key) => {
    columns ||= key === 'ColumnRef'
    subqueries ||= key === 'SubLink'
  })
  return columns && !subqueries
}

function appliesTo(alias: Scoped, nullableOnly: Scoped[] | undefined): boolean {
  if (nullableOnly) return nullableOnly.includes(alias)
  return !alias.nullable
}

// ── Routes ──

function routeOf(conjunct: Node, resolve: (ref: Node) => Column | undefined, operands: Operands): Route | undefined {
  const expr = conjunct.A_Expr
  if (!expr || namesOf(expr.name)[0] !== '=' || !expr.lexpr.ColumnRef) return undefined
  const column = resolve(expr.lexpr)
  if (!column) return undefined
  // The operands the condition compares with: routes key the values Postgres gave them.
  const operand = (node: Node, form?: 'list') => {
    if (!operands.isOperand(node)) return undefined
    return operands.of(node, { as: column, form })
  }
  const routeOfValues = (nodes: Node[]): Route | undefined => {
    const indexes = nodes.map((node) => operand(node)).filter((index) => index !== undefined)
    if (indexes.length < nodes.length) return undefined
    return { kind: 'values', column, values: indexes.map((index) => ({ kind: 'operand', index })), derived: false }
  }
  if (expr.kind === 'AEXPR_OP') return routeOfValues([expr.rexpr])
  if (expr.kind === 'AEXPR_IN') return expr.rexpr.List?.items && routeOfValues(expr.rexpr.List.items)
  if (expr.kind !== 'AEXPR_OP_ANY') return undefined
  const items = arrayItems(expr.rexpr, operands)
  if (items) return routeOfValues(items)
  const anyOf = operand(expr.rexpr, 'list')
  if (anyOf === undefined) return undefined
  return { kind: 'anyOf', column, anyOf, derived: false }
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
  if (a.kind === 'anyOf') return b.kind === 'anyOf' && a.anyOf === b.anyOf
  return b.kind === 'values' && JSON.stringify(a.values) === JSON.stringify(b.values)
}
