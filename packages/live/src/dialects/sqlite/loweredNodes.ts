// The names and nodes of the Postgres parse tree that `Lowering` writes SQLite's operators and calls with.

export {
  AGGREGATES,
  BOOLEAN_TESTS,
  callOf,
  caseOf,
  EXPRESSIONS,
  JOINS,
  not,
  OPERATORS,
  SET_OPERATIONS,
  withoutAffinity,
}

import { comparison, walk, type Node } from '../../core/tree.js'

const SET_OPERATIONS: Record<string, string> = {
  Union: 'SETOP_UNION',
  Intersect: 'SETOP_INTERSECT',
  Except: 'SETOP_EXCEPT',
}

const JOINS: Record<string, string> = {
  Join: 'JOIN_INNER',
  Inner: 'JOIN_INNER',
  CrossJoin: 'JOIN_INNER',
  Left: 'JOIN_LEFT',
  LeftOuter: 'JOIN_LEFT',
  Right: 'JOIN_RIGHT',
  RightOuter: 'JOIN_RIGHT',
  FullOuter: 'JOIN_FULL',
}

const BOOLEAN_TESTS = { IsTrue: 'IS_TRUE', IsNotTrue: 'IS_NOT_TRUE', IsFalse: 'IS_FALSE', IsNotFalse: 'IS_NOT_FALSE' }

const OPERATORS: Record<string, string> = {
  Eq: '=',
  NotEq: '<>',
  Lt: '<',
  LtEq: '<=',
  Gt: '>',
  GtEq: '>=',
  Plus: '+',
  Minus: '-',
  Multiply: '*',
  Divide: '/',
  Modulo: '%',
  StringConcat: '||',
  Arrow: '->',
  LongArrow: '->>',
}

/** The functions Postgres has expressions of their own for. */
const EXPRESSIONS = new Map<string, (args: Node[]) => Node>([
  ['coalesce', (args) => ({ CoalesceExpr: { args } })],
  ['ifnull', (args) => ({ CoalesceExpr: { args } })],
  // `nullif(a, b)` compares both without a column's affinity.
  [
    'nullif',
    ([a = NULL, b = NULL]) => caseWhen(comparison('AEXPR_OP', '=', withoutAffinity(a), withoutAffinity(b)), NULL, a),
  ],
  ['iif', ([condition, a, b]) => caseWhen(condition, a, b)],
])

/** SQLite's aggregates the lowering calls by the name of the Postgres aggregate meaning the same. */
const AGGREGATES = new Map([
  ['total', 'sum'],
  ['group_concat', 'string_agg'],
  ['json_group_array', 'json_agg'],
  ['jsonb_group_array', 'jsonb_agg'],
  ['json_group_object', 'json_object_agg'],
  ['jsonb_group_object', 'jsonb_object_agg'],
])

function callOf(name: string, args: Node[]): Node {
  return { FuncCall: { funcname: [{ String: { sval: name } }], args } }
}

const NULL: Node = { A_Const: { isnull: true } }

function caseWhen(expr: Node | undefined, result: Node | undefined, defresult: Node | undefined): Node {
  return caseOf({ args: [{ CaseWhen: { expr, result } }], defresult })
}

/** A `CaseExpr`, unless one of its conditions has a `COLLATE`: SQLite then compares the result under it too. */
function caseOf(node: Node): Node {
  let collates = false
  walk([node.arg, node.args.map((when: Node) => when.CaseWhen.expr)], (key) => {
    if (key === 'CollateClause') collates = true
  })
  if (collates) return callOf('sqlite:case', [node.arg, ...node.args, node.defresult].filter(Boolean))
  return { CaseExpr: node }
}

/** `node`'s value alone, compared without the affinity and the collation of a column it names. */
function withoutAffinity(node: Node): Node {
  if (node.RowExpr) return { RowExpr: { args: node.RowExpr.args.map(withoutAffinity) } }
  if (node.A_Const || node.ParamRef) return node
  return callOf('sqlite:value', [node])
}

function not(node: Node): Node {
  return { BoolExpr: { boolop: 'NOT_EXPR', args: [node] } }
}
