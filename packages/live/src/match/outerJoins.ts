export { asInnerJoins, extendedSides, testedItems, unpairFilteredSides, mayUse, pastJoins, pageOrder, refusesNulls }
export type { OuterJoin, ExtendedSide, JoinSide, JoinedItems }

// What tests the null-extended side of an outer join decides what its rows do to the result.

import { namesOf, unqualifiedName, walk, type Node } from '../core/tree.js'
import { columnOf, resolveColumn, sortExpressions } from './columns.js'
import { compileCondition } from './condition.js'
import type { Filter } from './filters.js'
import type { Operands } from './operands.js'
import type { Edge, Scope, Scoped } from './readShape.js'
import { filtersOuter, outerReferences } from './subqueryFilters.js'
import { mayBeTrue } from './truth.js'

/** An outer join of the outer `FROM` whose null-extended side is one table, and its conditions. */
type OuterJoin = { side: Scoped; on: Filter[] }

/** A null-extended side, by the `names` of its items: it's there only with a row of each of the items `needed`. */
type ExtendedSide = { names: string[]; needed: string[] }

/** A side of a join: its `FROM` item, and the names it adds to the scope. */
type JoinSide = { item: Node; names: string[] }

/** What a scope's joins tell of its items: the conditions, the null-extended sides, and the items of those that another
 *  outer join's `ON` tests, as a `WHERE` would (`tested`). */
type JoinedItems = { scope: Scope; filters: Filter[]; extendedSides: ExtendedSide[]; tested: Set<string> }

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
  const resolve = (ref: Node) => columnOf(alias, ref, scope)
  const nulls = Object.fromEntries(alias.table.columns.map((column) => [column.name, null]))
  return !mayBeTrue(compileCondition(conjunct, resolve, operands)(nulls, []))
}

/** The null-extended sides of a join of `type`, itself on one when `nullable`; `on`: its conditions, `undefined` for one
 *  that can't be told. `extended`: the items a join inside a side null-extends. */
function extendedSides(
  { type, nullable, on }: { type: string; nullable: boolean; on: (Node | undefined)[] },
  left: JoinSide,
  right: JoinSide,
  { scope, extended }: { scope: Scope; extended: ReadonlySet<string> },
): ExtendedSide[] {
  const usedBy = ({ item }: JoinSide, names: string[]) => {
    const uses = [...on, ...lateralItems(item)]
    return names.filter((name) => mayUse(uses, name, scope))
  }
  /** The rows of `side` are there only with one of `other`: any, when the `ON` uses none of its columns. */
  const attachedTo = (side: JoinSide, other: JoinSide) => {
    const used = usedBy(side, other.names)
    if (used.length === 0) return other.names
    return used
  }
  /** The rows of `side` are there without `other`, whose rows meet others of `side` once an item of theirs is `NULL`s. */
  const meeting = (side: JoinSide, other: JoinSide) => usedBy(side, other.names).filter((name) => extended.has(name))
  const extendedSide = (side: JoinSide, others: string[]): ExtendedSide => ({
    names: side.names,
    needed: [...usedBy(side, side.names), ...others],
  })
  if (type === 'JOIN_LEFT') return [extendedSide(right, attachedTo(right, left))]
  if (type === 'JOIN_RIGHT') return [extendedSide(left, attachedTo(left, right))]
  if (type === 'JOIN_FULL') return [extendedSide(left, meeting(left, right)), extendedSide(right, meeting(right, left))]
  const both = [...left.names, ...right.names]
  if (nullable) return [{ names: both, needed: both }]
  return []
}

/** The subqueries and functions in `item` that may use the columns of the items before it. */
function lateralItems(item: Node): Node[] {
  const items: Node[] = []
  walk(item, (key, value) => {
    if (key === 'RangeFunction' || (key === 'RangeSubselect' && value.lateral)) items.push(value)
  })
  return items
}

/** A null-extended side tested past its join's `ON` (in the `WHERE`, an inner join's `ON`, or the order of a page) may
 *  take the outer rows it attaches to out of the result, or bring them in, and so may the rows it needs: they are
 *  judged by their condition alone, not by those rows, but for an anti join's (`antiJoin()`). `order`: `pageOrder()`. */
function unpairFilteredSides(joined: JoinedItems, order: (Node | undefined)[]): void {
  const { scope, filters } = joined
  const tests = [...pastJoins(filters), ...order]
  for (const [name, alias] of scope.aliases) {
    if (!alias.nullable || alias.role !== 'top') continue
    const testing = tests.filter((test) => mayUse([test], name, scope))
    if (testing.length === 0 || joined.tested.has(name)) continue
    alias.role = 'other'
    const edge = antiJoin(alias, testing, filters, scope)
    if (edge) filtersOuter(edge, 'anti', scope)
  }
  for (const name of testedItems(tests, joined)) {
    const alias = scope.aliases.get(name)
    if (alias?.nullable && alias.role === 'top') alias.role = 'other'
  }
}

/** The items of null-extended sides `tests` may use, and those they need, which these need in turn. */
function testedItems(tests: (Node | undefined)[], joined: JoinedItems): Set<string> {
  const extended = joined.extendedSides.flatMap(({ names }) => names)
  const tested = new Set([...joined.tested, ...extended.filter((name) => mayUse(tests, name, joined.scope))])
  // A `Set` gives the names added while it's iterated too.
  for (const name of tested) {
    for (const { names, needed } of joined.extendedSides) {
      if (names.includes(name)) for (const each of needed) tested.add(each)
    }
  }
  return tested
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
  if (!isNull) return undefined
  return edge
}

/** The conditions the rows are tested by past their outer joins' `ON`: the `WHERE`, and an inner join's `ON`. */
function pastJoins(filters: Filter[]): Node[] {
  return filters.filter((filter) => !filter.nullableOnly).map((filter) => filter.conjunct)
}

/** The expressions a page is ordered by (`sortExpressions()`); none without `LIMIT` or `OFFSET`. */
function pageOrder(select: Node, scope: Scope): (Node | undefined)[] {
  if (!select.limitCount && !select.limitOffset) return []
  return sortExpressions(select, scope)
}

/** Whether `nodes` may use a column of the item `name` of the scope's `FROM`, in their subqueries too. An `undefined`
 *  node may use any. */
function mayUse(nodes: (Node | undefined)[], name: string | undefined, scope: Scope): boolean {
  if (nodes.includes(undefined)) return true
  const has = (column: string) => column === name || mayHave(name, column, scope)
  const isOfItem = (fields: Node[]) => {
    const qualifier = namesOf(fields).at(-2)
    if (qualifier !== undefined) return qualifier === name
    return has(unqualifiedName(fields))
  }
  let uses = false
  walk(nodes, (key, value) => {
    if (key === 'ColumnRef' && isOfItem(value.fields)) uses = true
  })
  return uses
}

/** Whether the item `name` may have `column`: one no table of the scope has is a subquery's. */
function mayHave(name: string | undefined, column: string, scope: Scope): boolean {
  const alias = name !== undefined && scope.aliases.get(name)
  if (alias) return alias.columns.has(column)
  return ![...scope.aliases.values()].some((each) => each.columns.has(column))
}
