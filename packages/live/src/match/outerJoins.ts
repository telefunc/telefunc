export { asInnerJoins, unpairFilteredSides, mayUse, pastJoins, pageOrder }
export type { OuterJoin }

// What tests the null-extended side of an outer join decides what its rows do to the result.

import { names, unqualifiedName, walk, type Node } from '../core/tree.js'
import { compileCondition } from './condition.js'
import { resolveColumn, sortExpressions, type Filter } from './filters.js'
import type { Operands } from './operands.js'
import type { Edge, Scope, Scoped } from './readShape.js'
import { filters as filtersOuter, outerReferences } from './subqueryFilters.js'
import { mayBeTrue } from './truth.js'

/** An outer join of the outer `FROM` whose null-extended side is one table, and its conditions. */
type OuterJoin = { side: Scoped; on: Filter[] }

/** `a LEFT JOIN b … WHERE b.x = 1` refuses an `a` row without a match in `b`, as an inner join does: read as one. Its
 *  `ON` then refuses the rows without a match in the joins before it. */
function asInnerJoins(joins: OuterJoin[], filters: Filter[], scope: Scope, operands: Operands): void {
  const refused = ({ side }: OuterJoin) =>
    side.nullable && filters.some((f) => !f.nullableOnly && refusesNulls(f.conjunct, side, scope, operands))
  for (let join = joins.find(refused); join; join = joins.find(refused)) {
    join.side.nullable = false
    for (const filter of join.on) filter.nullableOnly = undefined
  }
}

/** Whether `conjunct` is true for no row of `alias` that is all `NULL`s. */
function refusesNulls(conjunct: Node, alias: Scoped, scope: Scope, operands: Operands): boolean {
  const resolve = (ref: Node) => {
    const found = resolveColumn(ref, scope)
    return found?.alias === alias ? found.column : undefined
  }
  const nulls = Object.fromEntries(alias.table.columns.map((column) => [column.name, null]))
  return !mayBeTrue(compileCondition(conjunct, resolve, operands)(nulls, []))
}

/** A null-extended side tested past its join's `ON` (in the `WHERE`, an inner join's `ON`, or the order of a page) may
 *  take the outer rows it attaches to out of the result, or bring them in: its rows are judged by its condition alone,
 *  not by those rows, but for an anti join's (`antiJoin()`). `order`: `pageOrder()`. */
function unpairFilteredSides(filters: Filter[], order: (Node | undefined)[], scope: Scope): void {
  const tests = [...pastJoins(filters), ...order]
  for (const [name, alias] of scope.aliases) {
    const has = (column: string) => column === name || alias.columns.has(column)
    if (!alias.nullable || alias.role !== 'top') continue
    const testing = tests.filter((test) => mayUse([test], name, has))
    if (testing.length === 0) continue
    alias.role = 'other'
    const edge = antiJoin(alias, testing, filters, scope)
    if (edge) filtersOuter(edge, 'anti', scope)
  }
}

/** `a LEFT JOIN b ON b.x = a.y AND … WHERE b.z IS NULL`, `z` a column no row of `b` has a `NULL` in, or `x`: as
 *  `NOT EXISTS (SELECT … FROM b WHERE b.x = a.y AND …)`. Returns `b.x = a.y`. */
function antiJoin(alias: Scoped, tests: (Node | undefined)[], filters: Filter[], scope: Scope): Edge | undefined {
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

/** The conditions the rows are tested by past their outer joins' `ON`: the `WHERE`, and an inner join's `ON`. */
function pastJoins(filters: Filter[]): Node[] {
  return filters.filter((filter) => !filter.nullableOnly).map((filter) => filter.conjunct)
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
