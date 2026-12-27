export {
  namesOf,
  unqualifiedName,
  walk,
  tablesIn,
  isTemporary,
  isAggregateCall,
  splitAnd,
  byColumn,
  comparison,
  quote,
  sqlString,
  unionAll,
}
export type { Node, RangeVar }

import { assert } from '../util/assert.js'

// The parse tree the matcher reads, Postgres's (SQLite's statements are lowered into it), and what reads it: no parser.

/** A node of the Postgres parse tree: `{ SelectStmt: { ... } }`, `{ ColumnRef: { ... } }`, ... */
type Node = Record<string, any>
type RangeVar = { schemaname?: string; relname: string; alias?: { aliasname: string; colnames?: Node[] } }

/** `[{ String: { sval: 'public' } }, { String: { sval: 'todos' } }]` → `['public', 'todos']`; `*` for `A_Star`. */
function namesOf(list: Node[] | undefined): string[] {
  return (list ?? []).map((node) => {
    if (!node.String) return '*'
    return node.String.sval as string
  })
}

/** The last of `namesOf(list)`, of a list that has one: `todos` of `public.todos`, `*` of `t.*`. */
function unqualifiedName(list: Node[] | undefined): string {
  const name = namesOf(list).at(-1)
  assert(name !== undefined)
  return name
}

/** Calls `visit` on every node object below `node`, depth first; `visit` returning `false` skips the node's children. */
function walk(node: unknown, visit: (key: string, value: Node) => boolean | void): void {
  if (Array.isArray(node)) {
    for (const item of node) walk(item, visit)
    return
  }
  if (!node || typeof node !== 'object') return
  for (const [key, value] of Object.entries(node)) {
    if (!value || typeof value !== 'object') continue
    if (!Array.isArray(value) && visit(key, value) === false) continue
    walk(value, visit)
  }
}

/** Every table name mentioned below `node`, CTE names included (the catalog tells them apart). */
function tablesIn(node: unknown): RangeVar[] {
  const tables: RangeVar[] = []
  walk(node, (key, value) => {
    if (key === 'RangeVar' || key === 'relation') tables.push(value as RangeVar)
  })
  return tables
}

/** Whether a name means a temporary table of its session, those `temporary` names or one of `pg_temp`. */
function isTemporary({ schemaname, relname }: RangeVar, temporary: ReadonlySet<string> | undefined): boolean {
  if (schemaname) return schemaname === 'pg_temp'
  return temporary?.has(relname) ?? false
}

/** Whether a `FuncCall` node calls an aggregate: one of `aggregates` (`Catalog.aggregates`). */
function isAggregateCall(call: Node, aggregates: ReadonlySet<string>): boolean {
  if (call.agg_star) return true
  const name = namesOf(call.funcname).at(-1)
  return name !== undefined && aggregates.has(name)
}

/** The conjuncts of `a AND b AND …`. */
function splitAnd(node: Node | undefined): Node[] {
  if (!node) return []
  const tree = byColumn(node)
  if (tree.BoolExpr?.boolop === 'AND_EXPR') return (tree.BoolExpr.args as Node[]).flatMap(splitAnd)
  return [tree]
}

/** The orders that compare rows by their first columns that differ, each as those columns compare. */
const STRICT: Record<string, string> = { '<': '<', '<=': '<', '>': '>', '>=': '>' }

/** A comparison of rows as one of their columns: `(a, b) < (x, y)` as `a < x OR (a = x AND b < y)`. A list of values as
 *  the comparisons with each: `(a, b) IN ((1, 2), (3, 4))`, or `x IN (VALUES (1), (2))`. Any other node as it is. */
function byColumn(node: Node): Node {
  const listed = node.SubLink && valuesListed(node.SubLink)
  if (listed) return byColumn(comparison('AEXPR_IN', '=', node.SubLink.testexpr, { List: { items: listed } }))
  const { kind, name, lexpr, rexpr } = node.A_Expr ?? {}
  const left = lexpr?.RowExpr?.args as Node[] | undefined
  if (!left) return node
  const operator = namesOf(name)[0] ?? ''
  if (kind === 'AEXPR_IN') {
    const any = joined(
      'OR_EXPR',
      (rexpr.List.items as Node[]).map((row) => byColumn(comparison('AEXPR_OP', '=', lexpr, row))),
    )
    if (operator === '=') return any
    return { BoolExpr: { boolop: 'NOT_EXPR', args: [any] } }
  }
  const right = rexpr?.RowExpr?.args as Node[] | undefined
  if (kind !== 'AEXPR_OP' || right?.length !== left.length) return node
  const compared = (each: string, i: number) => comparison('AEXPR_OP', each, left[i] ?? {}, right[i] ?? {})
  const comparedEach = () => left.map((_, i) => compared(operator, i))
  if (operator === '=') return joined('AND_EXPR', comparedEach())
  if (operator === '<>') return joined('OR_EXPR', comparedEach())
  const strict = STRICT[operator]
  if (!strict) return node
  const last = left.length - 1
  let tree = compared(operator, last)
  for (let i = last - 1; i >= 0; i--)
    tree = joined('OR_EXPR', [compared(strict, i), joined('AND_EXPR', [compared('=', i), tree])])
  return tree
}

/** The values of `testexpr IN (VALUES …)`, each a row or its one column. */
function valuesListed({ subLinkType, testexpr, subselect, operName }: Node): Node[] | undefined {
  const { valuesLists, sortClause, limitCount, limitOffset, withClause } = subselect.SelectStmt
  if (subLinkType !== 'ANY_SUBLINK' || !testexpr || (operName && namesOf(operName)[0] !== '=')) return undefined
  if (!valuesLists || sortClause || limitCount || limitOffset || withClause) return undefined
  return (valuesLists as Node[]).map(({ List: { items } }) => {
    if (items.length === 1) return items[0]
    return { RowExpr: { args: items } }
  })
}

function joined(boolop: 'AND_EXPR' | 'OR_EXPR', args: Node[]): Node {
  return { BoolExpr: { boolop, args } }
}

function comparison(kind: string, operator: string, lexpr: Node | undefined, rexpr: Node | undefined): Node {
  return { A_Expr: { kind, name: [{ String: { sval: operator } }], lexpr, rexpr } }
}

/** `identifier` as a quoted SQL identifier. */
function quote(identifier: string): string {
  return `"${identifier.replace(/"/g, '""')}"`
}

/** `text` as a string in a statement. */
function sqlString(text: string): string {
  return `'${text.replace(/'/g, "''")}'`
}

/** The most `SELECT`s D1 takes in a `UNION ALL`: more go in subqueries. */
const MAX_UNION = 5

function unionAll(selects: string[]): string {
  if (selects.length <= MAX_UNION) return selects.join(' UNION ALL ')
  const unions: string[] = []
  for (let at = 0; at < selects.length; at += MAX_UNION)
    unions.push(`SELECT * FROM (${unionAll(selects.slice(at, at + MAX_UNION))}) AS part`)
  return unionAll(unions)
}
