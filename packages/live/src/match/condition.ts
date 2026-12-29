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
import { and, FALSE, mapTruth, not, NULL, or, TRUE, trueIf, UNKNOWN, type Truth } from './truth.js'
import { callOf, constantType, ownValue, readValue, typeOf, valueOf, type RowScope, type Value } from './values.js'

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
    if (boolop === 'AND_EXPR') return allOf(parts)
    return anyOf(parts)
  }
  if (node.A_Const?.boolval) return () => trueIf(node.A_Const.boolval.boolval)
  if (node.NullTest) {
    const value = valueOf(node.NullTest.arg, scope, { form: 'nullness' })
    const isNull = node.NullTest.nulltesttype === 'IS_NULL'
    return (row, operands) => {
      const text = readValue(value, row, operands)
      if (text === undefined) return TRUE | FALSE
      return trueIf((text === null) === isNull)
    }
  }
  if (node.BooleanTest) {
    const inner = scope.conditionOf(node.BooleanTest.arg)
    const test = booleanTest(node.BooleanTest.booltesttype)
    return (row, operands) => mapTruth(inner(row, operands), test)
  }
  if (node.A_Expr?.lexpr?.RowExpr) {
    const columns = byColumn(node)
    if (columns === node) return ANY_ROW
    return scope.conditionOf(columns)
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
    if (text === undefined) return UNKNOWN
    const isFalse = sameValue(text, falsy, type)
    if (isFalse === undefined) return UNKNOWN
    return trueIf(!isFalse)
  }
}

/** An operator on values; `undefined` when it's none of these: it may be a call of `Dialect.functions`. */
function compileExpression({ kind, name, lexpr, rexpr }: Node, scope: RowScope): Condition | undefined {
  const [operator] = namesOf(name)
  assert(operator !== undefined)
  const compared = (operator: string, other: Node) => comparison(operator, lexpr, other, scope)
  switch (kind) {
    case 'AEXPR_OP':
      if (!COMPARISONS.has(operator)) return undefined
      return compared(operator, rexpr)
    case 'AEXPR_DISTINCT':
      return isDistinct(lexpr, rexpr, scope)
    case 'AEXPR_NOT_DISTINCT':
      return negated(isDistinct(lexpr, rexpr, scope))
    case 'AEXPR_IN': {
      const any = anyOf(((rexpr.List?.items ?? []) as Node[]).map((item) => compared('=', item)))
      if (operator === '=') return any
      return negated(any)
    }
    case 'AEXPR_OP_ANY':
    case 'AEXPR_OP_ALL': {
      if (!COMPARISONS.has(operator)) return ANY_ROW
      const isAny = kind === 'AEXPR_OP_ANY'
      const items = arrayItems(rexpr, scope.operands)?.map((item) => compared(operator, item))
      if (!items) return comparisonWithList(lexpr, rexpr, { operator, isAny, scope })
      if (isAny) return anyOf(items)
      return allOf(items)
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
      if (operator.startsWith('!')) return negated(matches)
      return matches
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
  if (kinds.size > 1) return undefined
  return elements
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
  const [ownLeft, ownRight] = [ownValue(lexpr, scope), ownValue(rexpr, scope)]
  const [x, y] = [ownLeft && typeOf(ownLeft), ownRight && typeOf(ownRight)]
  const constant = constantType([lexpr, rexpr], scope)
  return {
    left: ownLeft ?? valueOf(lexpr, scope, comparisonWith(ownRight, constant)),
    right: ownRight ?? valueOf(rexpr, scope, comparisonWith(ownLeft, constant)),
    type: typeOfBoth(x, y, constant),
  }
}

/** The type values of the types `a` and `b` compare as; `otherwise`: that of two values without one. */
function typeOfBoth(a: ValueType | undefined, b: ValueType | undefined, otherwise?: ValueType): ValueType | undefined {
  if (a && b) return commonType(a, b)
  return a ?? b ?? otherwise
}

/** How a parameter or a constant is compared with `value`; two of them, as `constant`. */
function comparisonWith(value: Value | undefined, constant: ValueType | undefined): Comparison {
  if (!value) return { as: constant, form: 'computed' }
  if (value.kind === 'column') return { as: value.column }
  return { as: typeOf(value), form: 'computed' }
}

/** Never `NULL`: two `NULL`s aren't distinct, and a `NULL` is distinct from any other value. */
function isDistinct(lexpr: Node, rexpr: Node, scope: RowScope): Condition {
  const { left, right, type } = sidesOf(lexpr, rexpr, scope)
  return (row, operands) => {
    const [a, b] = [readValue(left, row, operands), readValue(right, row, operands)]
    if (a === undefined || b === undefined) return TRUE | FALSE
    if (a === null || b === null) return trueIf(a !== b)
    return truthOf('<>', a, b, type)
  }
}

/** `lexpr operator ANY (rexpr)`, or `ALL`: an array of the row's, or a parameter read item by item. */
function comparisonWithList(lexpr: Node, rexpr: Node, { operator, isAny, scope }: ListComparison): Condition {
  const { dialect } = scope.operands
  const array = arrayOfRow(rexpr, scope)
  const element = array && typeOf(array)?.element
  const value = valueOf(lexpr, scope, { as: element })
  const own = typeOf(value)
  const type = typeOfBoth(own, element)
  const list = array ?? valueOf(rexpr, scope, { as: type, form: 'list' })
  const itemsOf = (array: OperandValue) => {
    if (typeof array === 'string') return dialect.itemsOf?.(array)
    return array
  }
  return (row, operands) => {
    const items = itemsOf(arrayIn(list, row, operands))
    // `ANY` and `ALL` of a `NULL` array are `NULL`.
    if (items === null) return NULL
    if (!items) return UNKNOWN
    const left = readValue(value, row, operands)
    const truths = items.map((item) => truthOf(operator, left, item, type))
    if (isAny) return truths.reduce(or, FALSE)
    return truths.reduce(and, TRUE)
  }
}

/** An array computed from the row; `undefined` for an operand, whose items come as a list. */
function arrayOfRow(node: Node, scope: RowScope): Value | undefined {
  if (scope.operands.isOperand(node)) return undefined
  return valueOf(node, scope)
}

/** `list`'s array: an operand's items, or the row's in its text form. */
function arrayIn(list: Value, row: Row, operands: readonly OperandValue[]): OperandValue {
  if (list.kind === 'operand') return operands[list.index]
  return readValue(list, row, operands)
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
    return trueIf(same === (operator === '='))
  }
  const order = compareValues(a, b, type)
  if (order === undefined) return TRUE | FALSE
  return trueIf(satisfies(operator, order))
}

/** `lexpr LIKE rexpr`, with its `ESCAPE` or the database's own escape character. */
function like(lexpr: Node, rexpr: Node, scope: RowScope, caseInsensitive: boolean): Condition {
  const { catalog, dialect } = scope.operands
  const { text } = catalog.constants
  const [patternNode, escapeNode] = patternAndEscape(rexpr)
  const value = valueOf(lexpr, scope, { as: text })
  const pattern = valueOf(patternNode, scope, { form: 'pattern' })
  const escape = escapeNode && valueOf(escapeNode, scope, { as: text })
  const own = typeOf(value) ?? text
  const type = { ...own, collation: collationOf(own.collation, (typeOf(pattern) ?? text).collation) }
  const comparesAsText = likeable(type)
  const fold = (text: string) => {
    if (!caseInsensitive) return text
    return lowerCase(text, type.collation)
  }
  const escapeIn = (row: Row, operands: readonly OperandValue[]) => {
    if (!escape) return dialect.likeEscape
    return readValue(escape, row, operands)
  }
  const patterns = new WeakMap<readonly OperandValue[], CompiledPattern>()
  return (row, operands) => {
    const subject = readValue(value, row, operands)
    const searched = readValue(pattern, row, operands)
    const escapedBy = escapeIn(row, operands)
    if (subject === null || searched === null || escapedBy === null) return NULL
    if (subject === undefined || searched === undefined || (escape && escapedBy === undefined)) return UNKNOWN
    if (!comparesAsText) return TRUE | FALSE
    const folded = fold(padded(subject, type.charLength))
    let compiled = patterns.get(operands)
    if (compiled?.searched !== searched || compiled.escapedBy !== escapedBy) {
      compiled = { searched, escapedBy, matcher: likeToRegExp(searched, escapedBy, fold) }
      patterns.set(operands, compiled)
    }
    if (folded === undefined || !compiled.matcher) return TRUE | FALSE
    return trueIf(compiled.matcher.test(folded))
  }
}

/** The pattern of a `LIKE`, and what its `ESCAPE` gives. */
function patternAndEscape(node: Node): [pattern: Node, escape: Node | undefined] {
  const call = callOf(node)
  if (call?.name !== 'like_escape') return [node, undefined]
  const [pattern = node, escape] = call.args
  return [pattern, escape]
}

/** The last pattern a read tested its rows with. */
type CompiledPattern = { searched: string; escapedBy: string | undefined; matcher: RegExp | undefined }

/** `value` as a pattern sees it: one of a `char(length)` has spaces after it up to its length. */
function padded(value: string, length: number | undefined): string {
  if (length === undefined) return value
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
  const itself = (character = '') => escapeRegExp(fold(character) ?? '')
  for (let i = 0; i < characters.length; i++) {
    const character = characters[i]
    if (character === escape && i + 1 < characters.length) {
      i++
      parts.push(itself(characters[i]))
    } else if (character === '%') parts.push(ANY_TEXT)
    else if (character === '_') parts.push('[^]')
    else parts.push(itself(character))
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
  const is = (wanted: number, negate: boolean) => (x: number) => trueIf((x === wanted) !== negate)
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
