export { valueOf, ownValue, readValue, typeOf, constantType, callOf }
export type { Value, RowScope }

import type { Column } from '../core/catalog.js'
import type { Comparison } from '../core/dialect.js'
import { typeOfText } from '../core/functions.js'
import { comparison, namesOf, type Node } from '../core/tree.js'
import { isOneFamily, isText, type HiddenValue, type ValueType } from '../core/types.js'
import type { Row } from '../core/vocabulary.js'
import type { Condition } from './condition.js'
import type { OperandValue, Operands } from './operands.js'
import { isTrue, mayBeTrue, TRUE } from './truth.js'

/** Where a scalar's value comes from: a column of the row being tested, an operand of the read, or what the matcher
 *  computes of those. */
type Value = { kind: 'column'; column: Column } | { kind: 'operand'; index: number } | Computed | { kind: 'unknown' }

type Computed = {
  kind: 'computed'
  type: ValueType
  read: (row: Row, operands: readonly OperandValue[]) => HiddenValue
}

/** What a statement's expressions are read with, as ones of the row being tested. */
type RowScope = {
  /** The row's column a reference names; `undefined` when it's another table's. */
  resolve: (columnRef: Node) => Column | undefined
  /** Where the parameters and constants go. */
  operands: Operands
  conditionOf: (node: Node) => Condition
}

const UNKNOWN: Value = { kind: 'unknown' }

/** `node`'s value; `comparison`: how a parameter or a constant is compared. */
function valueOf(node: Node, scope: RowScope, comparison: Comparison = {}): Value {
  if (node.ColumnRef) {
    const column = scope.resolve(node)
    if (!column) return UNKNOWN
    return { kind: 'column', column }
  }
  if (scope.operands.isConstant(node)) {
    const index = scope.operands.of(node, comparison)
    if (index === undefined) return UNKNOWN
    return { kind: 'operand', index }
  }
  // A pattern's parts are read as the pattern is (`'%' || $1 || '%'`).
  if (comparison.form === 'pattern') return computed(node, scope, 'pattern') ?? UNKNOWN
  return computed(node, scope, 'computed') ?? UNKNOWN
}

/** `valueOf()` of what the row decides; `undefined` for a constant, which takes the type of what it's used with. */
function ownValue(node: Node, scope: RowScope): Value | undefined {
  if (scope.operands.isConstant(node)) return undefined
  return valueOf(node, scope)
}

type Form = 'pattern' | 'computed'

function computed(node: Node, scope: RowScope, form: Form): Value | undefined {
  if (node.CollateClause) return collated(node.CollateClause, scope)
  if (node.CoalesceExpr) return coalesced(node.CoalesceExpr.args, scope)
  if (node.CaseExpr) return chosen(node.CaseExpr, scope)
  if (node.A_Expr?.kind === 'AEXPR_NULLIF') return nullified(node.A_Expr, scope)
  return called(node, scope, form)
}

/** `undefined`: unknown. */
function readValue(value: Value, row: Row, operands: readonly OperandValue[]): HiddenValue {
  switch (value.kind) {
    case 'column':
      return row[value.column.name]
    case 'operand': {
      const operand = operands[value.index]
      if (typeof operand === 'string' || operand === null) return operand
      return undefined
    }
    case 'computed':
      return value.read(row, operands)
    case 'unknown':
      return undefined
  }
}

/** The type of a value of the row; `undefined` for an operand, which takes that of what it's compared with. */
function typeOf(value: Value): ValueType | undefined {
  if (value.kind === 'column') return value.column
  if (value.kind === 'computed') return value.type
  return undefined
}

/** The type of constants alone: a list's of whole numbers, or of texts. */
function constantType(nodes: Node[], { operands }: RowScope): ValueType | undefined {
  const { text, integer } = operands.catalog.constants
  const constants = nodes.filter((node) => !node.A_Const?.isnull)
  if (constants.length > 0 && constants.every((node) => node.A_Const?.ival)) return integer
  if (constants.every((node) => node.A_Const?.sval || operands.isText(node))) return text
  return undefined
}

/** `arg COLLATE collation`. */
function collated({ arg, collname }: Node, scope: RowScope): Value | undefined {
  const value = valueOf(arg, scope)
  const type = typeOf(value)
  const collation = scope.operands.dialect.collate(namesOf(collname).at(-1) ?? '')
  if (!type || !isText(type) || !collation) return undefined
  // SQLite still converts what it's compared with to the column's affinity.
  if (value.kind === 'column') return { kind: 'column', column: { ...value.column, collation } }
  return { kind: 'computed', type: { ...type, collation }, read: (row, operands) => readValue(value, row, operands) }
}

/** `nodes` as values of one type, theirs or, for constants alone, the constants'; `undefined` when they aren't. */
function ofOneType(nodes: Node[], scope: RowScope): { type: ValueType; values: Value[] } | undefined {
  const given = nodes.map((node) => ownValue(node, scope))
  const types = given.flatMap((value) => (value && typeOf(value)) ?? [])
  const [as = constantType(nodes, scope)] = types
  if (!as || types.some((type) => !isOneFamily(type.base, as.base))) return undefined
  const values = nodes.map((node, i) => given[i] ?? valueOf(node, scope, { as, form: 'computed' }))
  if (values.some((value) => value.kind === 'unknown')) return undefined
  if (!isText(as)) return { type: as, values }
  return { type: typeOfText(types, scope.operands.catalog.constants), values }
}

/** `COALESCE(…)`: the first value that isn't `NULL`. */
function coalesced(args: Node[], scope: RowScope): Value | undefined {
  const listed = ofOneType(args, scope)
  if (!listed) return undefined
  const read = (row: Row, operands: readonly OperandValue[]) => {
    for (const value of listed.values) {
      const text = readValue(value, row, operands)
      if (text !== null) return text
    }
    return null
  }
  return { kind: 'computed', type: listed.type, read }
}

/** `CASE [arg] WHEN … THEN … ELSE … END`: the result of the first condition that holds. */
function chosen({ arg, args, defresult }: Node, scope: RowScope): Computed | undefined {
  const whens = (args as Node[]).map((when) => when.CaseWhen as Node)
  const conditions = whens.map(({ expr }) => {
    if (!arg) return scope.conditionOf(expr)
    return scope.conditionOf(comparison('AEXPR_OP', '=', arg, expr))
  })
  const listed = ofOneType([...whens.map((when) => when.result), defresult ?? { A_Const: { isnull: true } }], scope)
  if (!listed) return undefined
  const read = (row: Row, operands: readonly OperandValue[]) => {
    for (const [i, value] of listed.values.entries()) {
      // `ELSE` has no condition.
      const truth = conditions[i]?.(row, operands) ?? TRUE
      if (isTrue(truth)) return readValue(value, row, operands)
      if (mayBeTrue(truth)) return undefined
    }
    return null
  }
  return { kind: 'computed', type: listed.type, read }
}

/** `NULLIF(a, b)`: `a`, unless it equals `b`, whose collation counts too. */
function nullified({ lexpr, rexpr }: Node, scope: RowScope): Value | undefined {
  const equal = { CaseWhen: { expr: comparison('AEXPR_OP', '=', lexpr, rexpr), result: { A_Const: { isnull: true } } } }
  const value = chosen({ args: [equal], defresult: lexpr }, scope)
  const other = typeOf(valueOf(rexpr, scope))
  if (!value || !other || !isText(other)) return value
  return { ...value, type: typeOfText([value.type, other], scope.operands.catalog.constants) }
}

/** A call of a function, an operator or a cast the matcher computes (`Dialect.functions`). */
function called(node: Node, scope: RowScope, form: Form): Value | undefined {
  const { catalog, dialect } = scope.operands
  const call = callOf(node)
  // One of the app's by that name may do anything.
  if (!call || catalog.functions.has(call.name)) return undefined
  const given = call.args.map((arg) => ownValue(arg, scope))
  const types = given.map((value, i) => {
    if (value) return typeOf(value)
    return call.args[i]?.A_Const?.ival && catalog.constants.integer
  })
  const computation = dialect.functions.get(call.name)?.(types, catalog.constants)
  if (!computation) return undefined
  const values = call.args.map((arg, i) => given[i] ?? valueOf(arg, scope, { as: computation.takes[i], form }))
  if (values.some((value) => value.kind === 'unknown')) return undefined
  const read = (row: Row, operands: readonly OperandValue[]) => {
    const texts = values.map((value) => readValue(value, row, operands))
    if (texts.includes(null)) return null
    if (texts.includes(undefined)) return undefined
    const [a, b, c] = texts
    return computation.of(a ?? '', b ?? '', c ?? '')
  }
  return { kind: 'computed', type: computation.returns, read }
}

/** The function, operator or cast (`::type`) `node` calls, by its name in `Dialect.functions`. */
function callOf(node: Node): { name: string; args: Node[] } | undefined {
  const { FuncCall: call, A_Expr: expr, TypeCast: cast } = node
  if (call) {
    const name = ownName(call.funcname)
    const isPlain = !call.over && !call.agg_star && !call.agg_distinct && !call.agg_filter && !call.func_variadic
    if (name === undefined || !isPlain) return undefined
    return { name, args: call.args ?? [] }
  }
  if (expr) {
    const operator = ownName(expr.name)
    if (operator === undefined || expr.kind !== 'AEXPR_OP') return undefined
    return { name: operator, args: [expr.lexpr, expr.rexpr].filter(Boolean) }
  }
  if (!cast) return undefined
  const { names: typeName, typmods, arrayBounds } = cast.typeName
  const name = ownName(typeName)
  if (name === undefined || typmods || arrayBounds) return undefined
  return { name: `::${name}`, args: [cast.arg] }
}

/** The name of one of the database's own functions, operators or types; `undefined` in a schema of the app's. */
function ownName(qualified: Node[]): string | undefined {
  const [first, second, ...more] = namesOf(qualified)
  if (second === undefined) return first
  if (first !== 'pg_catalog' || more.length > 0) return undefined
  return second
}
