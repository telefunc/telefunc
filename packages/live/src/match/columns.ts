export {
  resolveColumn,
  columnOf,
  aliasesOf,
  columnSql,
  sortExpressions,
  mayList,
  cteNamed,
  markReferenced,
  referencesAll,
}

// The columns a statement's expressions name, those its `ORDER BY` sorts by, and those a query may list.

import type { Column } from '../core/catalog.js'
import { namesOf, quote, unqualifiedName, walk, type Node } from '../core/tree.js'
import { assert } from '../util/assert.js'
import type { Scope, Scoped } from './readShape.js'

/** The columns a table has without declaring them: Postgres's system columns, and SQLite's names of the rowid. No row
 *  of a change holds them. */
const SYSTEM_COLUMNS = new Set(['tableoid', 'xmin', 'cmin', 'xmax', 'cmax', 'ctid', 'rowid', '_rowid_', 'oid'])

/** The alias and column `ref` names, in `scope` or the nearest scope around it; `undefined` for `*`, or when which
 *  column it names can't be told (of a subquery or function in `FROM`, of either of two tables). */
function resolveColumn(ref: Node, scope: Scope): { alias: Scoped; column: Column } | undefined {
  const name = unqualifiedName(ref.ColumnRef.fields)
  if (name === '*') return undefined
  const qualifier = namesOf(ref.ColumnRef.fields).at(-2)
  if (qualifier === undefined) return unqualifiedColumn(name, scope)
  return qualifiedColumn(qualifier, name, scope)
}

/** The column of `alias` that `ref`, in `scope`, names; `undefined` when it's another table's, or can't be told. */
function columnOf(alias: Scoped, ref: Node, scope: Scope): Column | undefined {
  const found = resolveColumn(ref, scope)
  if (found?.alias !== alias) return undefined
  return found.column
}

/** `qualifier.name`: the column of the nearest alias named `qualifier`. */
function qualifiedColumn(qualifier: string, name: string, scope: Scope): { alias: Scoped; column: Column } | undefined {
  for (let s: Scope | undefined = scope; s; s = s.parent) {
    if (s.opaque.has(qualifier)) return undefined
    const alias = s.aliases.get(qualifier)
    if (alias) {
      const column = alias.columns.get(name)
      return column && { alias, column }
    }
  }
  return undefined
}

/** `name`: the column of the one table of the nearest scope having a column so named. */
function unqualifiedColumn(name: string, scope: Scope): { alias: Scoped; column: Column } | undefined {
  for (let s: Scope | undefined = scope; s; s = s.parent) {
    const candidates: { alias: Scoped; column: Column }[] = []
    for (const alias of s.aliases.values()) {
      const column = alias.columns.get(name)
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
    if (!node.ColumnRef) return node
    const [name, ...more] = namesOf(node.ColumnRef.fields)
    // A qualified name is a column of the input; an unqualified one names an item of the select list first.
    if (name === undefined || more.length > 0) return node
    return sortedByName(targets, name, node, scope)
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
  if (alsoLabeled.length > 0) return undefined
  if (labeled) return labeled.ResTarget.val
  const unlabeled = targets.filter((t) => !t.ResTarget.name).map((t) => t.ResTarget.val as Node)
  if (unlabeled.some((val) => !implicitName(val))) return undefined
  const named = unlabeled.filter((val) => implicitName(val) === name)
  if (named.length > 1) return undefined
  return named[0] ?? node
}

/** Whether the item `val` of the select list of `scope` is a `*` or a `t.*` that may list a column named `name`: one of
 *  its tables has one, or a subquery or function in its `FROM` may. */
function wildcardMayList(val: Node, name: string, scope: Scope): boolean {
  if (!val.ColumnRef) return false
  const fields = namesOf(val.ColumnRef.fields)
  if (fields.at(-1) !== '*') return false
  const qualifier = fields.at(-2)
  const listed = (each: string) => qualifier === undefined || each === qualifier
  if ([...scope.opaque].some(listed)) return true
  return [...scope.aliases].some(([each, alias]) => listed(each) && alias.columns.has(name))
}

/** The name Postgres gives an item of the select list without `AS`, when it's that of its column or function:
 *  `undefined` for the other forms, whose names it takes from what they hold (`min` for `(select min(v) …)`). */
function implicitName(node: Node): string | undefined {
  if (node.ColumnRef) return namesOf(node.ColumnRef.fields).at(-1)
  if (node.FuncCall) return namesOf(node.FuncCall.funcname).at(-1)
  return undefined
}

/** Whether the rows of `select`, analyzed in `scope` if it already is, may have a column named `name`. */
function mayList(select: Node, name: string, scope: Scope | undefined): boolean {
  // The first `SELECT` of a `UNION` names its columns. Its scope isn't kept: a `*` of it may list any.
  if (select.larg) return mayList(select.larg, name, undefined)
  if (!select.targetList) return true
  return (select.targetList as Node[]).some(({ ResTarget: { name: label, val } }) => {
    const listed = label ?? implicitName(val)
    if (listed === '*') return !scope || wildcardMayList(val, name, scope)
    return listed === undefined || listed === name
  })
}

/** The `WITH` query `name` means in `scope`, and the scope around it. */
function cteNamed(name: string, scope: Scope): { select?: Node | undefined; around: Scope | undefined } | undefined {
  for (let s: Scope | undefined = scope; s; s = s.parent)
    if (s.cte?.name === name) return { select: s.cte.select, around: s.parent }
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
  const fields = namesOf(columnRef.fields)
  const name = unqualifiedName(columnRef.fields)
  for (let s: Scope | undefined = scope; s; s = s.parent) {
    for (const alias of s.aliases.values()) {
      const qualifierMatches = fields.length < 2 || fields.at(-2) === alias.name
      const wholeRow = fields.length === 1 && name === alias.name
      if (!qualifierMatches && !wholeRow) continue
      const column = alias.columns.get(name)
      if (name === '*' || wholeRow) referencesAll(alias)
      else if (column || SYSTEM_COLUMNS.has(name)) alias.referenced.add(column?.name ?? name)
    }
  }
}

function referencesAll(alias: Scoped): void {
  for (const column of alias.columns.values()) alias.referenced.add(column.name)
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

/** `column` of an alias, one it lists, as the statement can name it. */
function columnSql({ name, columns }: Pick<Scoped, 'name' | 'columns'>, column: Column): string {
  const listed = [...columns].find(([, each]) => each === column)
  assert(listed)
  return `${quote(name)}.${quote(listed[0])}`
}
