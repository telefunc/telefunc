export { compileCondition, rowScope, inListCondition, arrayItems, allOf, anyOf, negated, EVERY_ROW, ANY_ROW }
export { COMPARISONS, satisfies }
export type { Condition }

import type { Column } from '../core/catalog.js'
import { collationOf, lowerCase } from '../core/collation.js'
import type { Comparison } from '../core/dialect.js'
import type { Node } from '../core/tree.js'
import { byColumn, namesOf } from '../core/tree.js'
import { commonType, compareValues, likeable, sameValue, type HiddenValue, type ValueType } from '../core/types.js'
import type { Row } from '../core/vocabulary.js'
import { assert } from '../util/assert.js'
import type { OperandValue, Operands } from './operands.js'
import { and, FALSE, mapTruth, not, NULL, or, TRUE, UNKNOWN, type Truth } from './truth.js'
import { callOf, constantType, readValue, typeOf, valueOf, type RowScope, type Value } from './values.js'

/** A test of one row, given the read's operands (`Operands`) as Postgres gave them. */
type Condition = (row: Row, operands: readonly OperandValue[]) => Truth

/** Holds on every row. */
const EVERY_ROW: Condition = () => TRUE
/** May hold on any row, or not. */
const ANY_ROW: Condition = () => UNKNOWN

/** Compiles `node` into a test of one row. `resolve` maps a column reference to the row's column, or `undefined` when
 *  it belongs to another table: then the condition says nothing about the row (all outcomes possible). Parameters
 *  and constants become operands in `registry`. */
function compileCondition(node: Node, resolve: RowScope['resolve'], operands: Operands): Condition {
  return conditionIn(rowScope(resolve, operands), node)
}

function rowScope(resolve: RowScope['resolve'], operands: Operands): RowScope {
  const scope: RowScope = { resolve, operands, conditionOf: (node) => conditionIn(scope, node) }
  return scope
}

function conditionIn(scope: RowScope, node: Node): Condition {
  if (node.BoolExpr) {
    const { boolop, args } = node.BoolExpr
    const parts = (args as Node[]).map(scope.conditionOf)
    if (boolop === 'NOT_EXPR') {
      const [part] = parts
      assert(part)
      return (row, operands) => not(part(row, operands))
    }
    return boolop === 'AND_EXPR' ? allOf(parts) : anyOf(parts)
  }
  if (node.A_Const?.boolval) return () => (node.A_Const.boolval.boolval ? TRUE : FALSE)
  if (node.NullTest) {
    const value = valueOf(node.NullTest.arg, scope, { form: 'nullness' })
    const isNull = node.NullTest.nulltesttype === 'IS_NULL'
    return (row, operands) => {
      const text = readValue(value, row, operands)
      if (text === undefined) return TRUE | FALSE
      return (text === null) === isNull ? TRUE : FALSE
    }
  }
  if (node.BooleanTest) {
    const inner = scope.conditionOf(node.BooleanTest.arg)
    const test = booleanTest(node.BooleanTest.booltesttype)
    return (row, operands) => mapTruth(inner(row, operands), test)
  }
  if (node.A_Expr?.lexpr?.RowExpr) {
    const columns = byColumn(node)
    return columns === node ? ANY_ROW : scope.conditionOf(columns)
  }
  return (node.A_Expr && compileExpression(node.A_Expr, scope)) ?? truthOfValue(node, scope)
}

/** The one value a value that is a condition itself is false for, by category: SQLite takes a number as one. */
const FALSY: Record<string, string> = { B: 'false', N: '0' }

/** A column, a parameter or a function's result as a condition itself. */
function truthOfValue(node: Node, scope: RowScope): Condition {
  const { boolean } = scope.operands.catalog.constants
  const value = valueOf(node, scope, { as: boolean })
  const type = typeOf(value) ?? boolean
  const falsy = FALSY[type.category]
  if (falsy === undefined) return ANY_ROW
  return (row, operands) => {
    const text = readValue(value, row, operands)
    if (text === null) return NULL
    const same = text === undefined ? undefined : sameValue(text, falsy, type)
    if (same === undefined) return UNKNOWN
    return same ? FALSE : TRUE
  }
}

/** An operator on values; `undefined` when it's none of these: it may be a call of `Dialect.functions`. */
function compileExpression({ kind, name, lexpr, rexpr }: Node, scope: RowScope): Condition | undefined {
  const [operator] = namesOf(name)
  assert(operator !== undefined)
  const compared = (operator: string, other: Node) => comparison(operator, lexpr, other, scope)
  switch (kind) {
    case 'AEXPR_OP':
      return COMPARISONS.has(operator) ? compared(operator, rexpr) : undefined
    case 'AEXPR_DISTINCT':
      return isDistinct(lexpr, rexpr, scope)
    case 'AEXPR_NOT_DISTINCT':
      return negated(isDistinct(lexpr, rexpr, scope))
    case 'AEXPR_IN': {
      const any = anyOf(((rexpr.List?.items ?? []) as Node[]).map((item) => compared('=', item)))
      return operator === '=' ? any : negated(any)
    }
    case 'AEXPR_OP_ANY':
    case 'AEXPR_OP_ALL': {
      if (!COMPARISONS.has(operator)) return ANY_ROW
      const isAny = kind === 'AEXPR_OP_ANY'
      const items = arrayItems(rexpr, scope.operands)?.map((item) => compared(operator, item))
      if (!items) return comparisonWithList(lexpr, rexpr, { operator, isAny, scope })
      return isAny ? anyOf(items) : allOf(items)
    }
    case 'AEXPR_BETWEEN':
      return between(compared, rexpr.List.items)
    case 'AEXPR_NOT_BETWEEN':
      return negated(between(compared, rexpr.List.items))
    case 'AEXPR_BETWEEN_SYM':
      return betweenSymmetric(compared, rexpr.List.items)
    case 'AEXPR_NOT_BETWEEN_SYM':
      return negated(betweenSymmetric(compared, rexpr.List.items))
    case 'AEXPR_LIKE':
    case 'AEXPR_ILIKE': {
      const matches = like(lexpr, rexpr, scope, kind === 'AEXPR_ILIKE')
      return operator.startsWith('!') ? negated(matches) : matches
    }
    default:
      return undefined
  }
}

type Compared = (operator: string, other: Node) => Condition

function between(compared: Compared, [low, high]: Node[]): Condition {
  assert(low)
  assert(high)
  return allOf([compared('>=', low), compared('<=', high)])
}

function betweenSymmetric(compared: Compared, [low, high]: Node[]): Condition {
  assert(low)
  assert(high)
  return anyOf([between(compared, [low, high]), between(compared, [high, low])])
}

function negated(condition: Condition): Condition {
  return (row, operands) => not(condition(row, operands))
}

/** The elements of `ARRAY[…]`, when each is an operand of one kind: as an `IN` list, each compares with the column as
 *  the array's element type does. Elements of several types make the array of a type they're cast to, which may
 *  compare as another type than each element (`ARRAY[1, 2.5]` is a `numeric[]`). */
function arrayItems(node: Node, operands: Operands): Node[] | undefined {
  const elements = node.A_ArrayExpr?.elements as Node[] | undefined
  if (!elements?.every((element) => operands.isOperand(element))) return undefined
  const kinds = new Set(elements.filter((e) => !e.A_Const?.isnull).map(operandKind))
  return kinds.size <= 1 ? elements : undefined
}

/** A typed operand's type as written, or `untyped` for a parameter or a quoted constant; a value of the session's has a
 *  kind of its own. */
function operandKind(node: Node): string {
  if (node.TypeCast) return JSON.stringify([namesOf(node.TypeCast.typeName.names), node.TypeCast.typeName.arrayBounds])
  if (!node.ParamRef && !node.A_Const) return JSON.stringify(node)
  if (node.ParamRef || node.A_Const.sval) return 'untyped'
  const kind = Object.keys(node.A_Const).find((key) => key !== 'location')
  assert(kind !== undefined)
  return kind
}

/** `column IN (values)` built from values the matcher derived itself. */
function inListCondition(column: Column, values: Value[]): Condition {
  return anyOf(
    values.map((value) => (row, operands) => truthOf('=', row[column.name], readValue(value, row, operands), column)),
  )
}

function allOf(conditions: Condition[]): Condition {
  const [first, ...rest] = conditions
  if (!first) return EVERY_ROW
  if (rest.length === 0) return first
  return (row, operands) => conditions.reduce((acc, condition) => and(acc, condition(row, operands)), TRUE)
}

function anyOf(conditions: Condition[]): Condition {
  return (row, operands) => conditions.reduce((acc, condition) => or(acc, condition(row, operands)), FALSE)
}

// ── Comparisons ──

/** Whether `order`, of a value compared with another, satisfies `operator`, one of `COMPARISONS`. */
function satisfies(operator: string, order: -1 | 0 | 1): boolean {
  const comparison = COMPARISONS.get(operator)
  assert(comparison)
  return comparison(order)
}

const COMPARISONS = new Map<string, (c: -1 | 0 | 1) => boolean>([
  ['=', (c) => c === 0],
  ['<>', (c) => c !== 0],
  ['!=', (c) => c !== 0],
  ['<', (c) => c < 0],
  ['<=', (c) => c <= 0],
  ['>', (c) => c > 0],
  ['>=', (c) => c >= 0],
])

/** `lexpr operator rexpr`, a parameter or a constant read as the other side's type. */
function comparison(operator: string, lexpr: Node, rexpr: Node, scope: RowScope): Condition {
  const { left, right, type } = sidesOf(lexpr, rexpr, scope)
  return (row, operands) => truthOf(operator, readValue(left, row, operands), readValue(right, row, operands), type)
}

/** Both sides of a comparison, and the type they compare as: `undefined` when it isn't known. */
function sidesOf(
  lexpr: Node,
  rexpr: Node,
  scope: RowScope,
): { left: Value; right: Value; type: ValueType | undefined } {
  const own = (node: Node) => (scope.operands.isConstant(node) ? undefined : valueOf(node, scope))
  const [ownLeft, ownRight] = [own(lexpr), own(rexpr)]
  const [x, y] = [ownLeft && typeOf(ownLeft), ownRight && typeOf(ownRight)]
  const constant = constantType([lexpr, rexpr], scope)
  return {
    left: ownLeft ?? valueOf(lexpr, scope, comparisonWith(ownRight, constant)),
    right: ownRight ?? valueOf(rexpr, scope, comparisonWith(ownLeft, constant)),
    type: x && y ? commonType(x, y) : (x ?? y ?? constant),
  }
}

/** How a parameter or a constant is compared with `value`; two of them, as `constant`. */
function comparisonWith(value: Value | undefined, constant: ValueType | undefined): Comparison {
  return { as: value ? typeOf(value) : constant, form: value?.kind === 'column' ? undefined : 'computed' }
}

/** Never `NULL`: two `NULL`s aren't distinct, and a `NULL` is distinct from any other value. */
function isDistinct(lexpr: Node, rexpr: Node, scope: RowScope): Condition {
  const { left, right, type } = sidesOf(lexpr, rexpr, scope)
  return (row, operands) => {
    const [a, b] = [readValue(left, row, operands), readValue(right, row, operands)]
    if (a === undefined || b === undefined) return TRUE | FALSE
    if (a === null || b === null) return a === b ? FALSE : TRUE
    return truthOf('<>', a, b, type)
  }
}

/** `lexpr operator ANY (rexpr)`, or `ALL`: an array of the row's, or a parameter read item by item. */
function comparisonWithList(lexpr: Node, rexpr: Node, { operator, isAny, scope }: ListComparison): Condition {
  const { dialect } = scope.operands
  const array = scope.operands.isOperand(rexpr) ? undefined : valueOf(rexpr, scope)
  const element = array && typeOf(array)?.element
  const value = valueOf(lexpr, scope, { as: element })
  const own = typeOf(value)
  const type = own && element ? commonType(own, element) : (own ?? element)
  const list = array ?? valueOf(rexpr, scope, { as: type, form: 'list' })
  return (row, operands) => {
    const text = list.kind === 'operand' ? operands[list.index] : readValue(list, row, operands)
    const items = typeof text === 'string' ? dialect.itemsOf?.(text) : text
    // `ANY` and `ALL` of a `NULL` array are `NULL`.
    if (items === null) return NULL
    if (!items) return UNKNOWN
    const left = readValue(value, row, operands)
    const truths = items.map((item) => truthOf(operator, left, item, type))
    return isAny ? truths.reduce(or, FALSE) : truths.reduce(and, TRUE)
  }
}

type ListComparison = { operator: string; isAny: boolean; scope: RowScope }

/** `a operator b`, both in the database's text form, compared as values of `type` (`undefined`: unknown). */
function truthOf(operator: string, a: HiddenValue, b: HiddenValue, type: ValueType | undefined): Truth {
  if (a === null || b === null) return NULL
  if (a === undefined || b === undefined) return UNKNOWN
  if (!type) return TRUE | FALSE
  if (operator === '=' || operator === '<>' || operator === '!=') {
    const same = sameValue(a, b, type)
    if (same === undefined) return TRUE | FALSE
    return same === (operator === '=') ? TRUE : FALSE
  }
  const order = compareValues(a, b, type)
  if (order === undefined) return TRUE | FALSE
  return satisfies(operator, order) ? TRUE : FALSE
}

/** `lexpr LIKE rexpr`, with its `ESCAPE` or the database's own escape character. */
function like(lexpr: Node, rexpr: Node, scope: RowScope, caseInsensitive: boolean): Condition {
  const { catalog, dialect } = scope.operands
  const { text } = catalog.constants
  const escaped = callOf(rexpr)
  const [patternNode = rexpr, escapeNode] = escaped?.name === 'like_escape' ? escaped.args : []
  const value = valueOf(lexpr, scope, { as: text })
  const pattern = valueOf(patternNode, scope, { form: 'pattern' })
  const escape = escapeNode && valueOf(escapeNode, scope, { as: text })
  const own = typeOf(value) ?? text
  const type = { ...own, collation: collationOf(own.collation, (typeOf(pattern) ?? text).collation) }
  const comparesAsText = likeable(type)
  const fold = (text: string) => (caseInsensitive ? lowerCase(text, type.collation) : text)
  const patterns = new WeakMap<readonly OperandValue[], CompiledPattern>()
  return (row, operands) => {
    const subject = readValue(value, row, operands)
    const searched = readValue(pattern, row, operands)
    const escapedBy = escape ? readValue(escape, row, operands) : dialect.likeEscape
    if (subject === null || searched === null || escapedBy === null) return NULL
    if (subject === undefined || searched === undefined || (escape && escapedBy === undefined)) return UNKNOWN
    if (!comparesAsText) return TRUE | FALSE
    // A pattern sees a `char(n)` value padded to its length.
    const padded = type.charLength === undefined ? subject : padTo(subject, type.charLength)
    const folded = fold(padded)
    let compiled = patterns.get(operands)
    if (compiled?.searched !== searched || compiled.escapedBy !== escapedBy) {
      compiled = { searched, escapedBy, matcher: likeToRegExp(searched, escapedBy, fold) }
      patterns.set(operands, compiled)
    }
    if (folded === undefined || !compiled.matcher) return TRUE | FALSE
    return compiled.matcher.test(folded) ? TRUE : FALSE
  }
}

/** The last pattern a read tested its rows with. */
type CompiledPattern = { searched: string; escapedBy: string | undefined; matcher: RegExp | undefined }

/** `value` with spaces after it up to `length` characters. */
function padTo(value: string, length: number): string {
  return value + ' '.repeat(Math.max(0, length - [...value].length))
}

/** What `%` matches. */
const ANY_TEXT = '[^]*'

/** `undefined` when `fold`, which changes the case of the pattern's own letters, doesn't tell. */
function likeToRegExp(
  pattern: string,
  escape: string | undefined,
  fold: (text: string) => string | undefined,
): RegExp | undefined {
  if (fold(pattern) === undefined) return undefined
  const parts: string[] = []
  const characters = [...pattern]
  for (let i = 0; i < characters.length; i++) {
    const character = characters[i]
    const escaped = character === escape ? characters[i + 1] : undefined
    if (escaped !== undefined) i++
    if (escaped === undefined && character === '%') parts.push(ANY_TEXT)
    else if (escaped === undefined && character === '_') parts.push('[^]')
    else parts.push(escapeRegExp(fold(escaped ?? character ?? '') ?? ''))
  }
  // An end is left open rather than matched by `[^]*`, which takes several times as long.
  let [start, end] = [0, parts.length]
  while (parts[start] === ANY_TEXT) start++
  while (end > start && parts[end - 1] === ANY_TEXT) end--
  const source = parts.slice(start, end)
  if (start === 0) source.unshift('^')
  if (end === parts.length) source.push('$')
  return new RegExp(source.join(''), 'u')
}

function escapeRegExp(c: string): string {
  return c.replace(/[.*+?^${}()|[\]\\/]/g, '\\$&')
}

function booleanTest(kind: string): (x: number) => number {
  const is = (wanted: number, negate: boolean) => (x: number) => ((x === wanted) !== negate ? TRUE : FALSE)
  switch (kind) {
    case 'IS_TRUE':
      return is(TRUE, false)
    case 'IS_NOT_TRUE':
      return is(TRUE, true)
    case 'IS_FALSE':
      return is(FALSE, false)
    case 'IS_NOT_FALSE':
      return is(FALSE, true)
    case 'IS_UNKNOWN':
      return is(NULL, false)
    default:
      return is(NULL, true)
  }
}
