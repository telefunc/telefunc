export {
  compileCondition,
  inListCondition,
  arrayItems,
  allOf,
  mayBeTrue,
  isTrue,
  ALWAYS,
  TRUE,
  FALSE,
  NULL,
  and,
  or,
  not,
}
export { COMPARISONS, satisfies }
export type { Condition, Truth, ValueSource }

import type { Column } from '../core/catalog.js'
import type { Comparison } from '../core/dialect.js'
import type { Node } from '../core/tree.js'
import { byColumn, names } from '../core/tree.js'
import { compareValues, hasCanonicalText, isJson, likeable, memberText, MEMBER_TEXT } from '../core/types.js'
import type { Row } from '../core/vocabulary.js'
import { assert } from '../util/assert.js'
import { isOperand, type OperandValue, type Operands } from './operands.js'

/** The SQL truth values a condition may take on a row, as bits: `TRUE`, `FALSE`, `NULL`. Several bits are set when
 *  the outcome can't be told from the row (an unknown column, an operator not reproduced here). */
type Truth = number
const TRUE = 1
const FALSE = 2
const NULL = 4
const ALWAYS: Condition = () => TRUE | FALSE | NULL

/** A test of one row, given the read's operands (`Operands`) as Postgres gave them. */
type Condition = (row: Row, operands: readonly OperandValue[]) => Truth

/** Where a scalar's value comes from: a column of the row being tested, a member of its `json` or `jsonb` column by a
 *  constant key (`column ->> 'key'`), or an operand of the read. */
type ValueSource =
  | { kind: 'column'; column: Column }
  | { kind: 'member'; column: Column; key: string }
  | { kind: 'operand'; index: number }
  | { kind: 'unknown' }

/** Compiles `node` into a test of one row. `resolve` maps a column reference to the row's column, or `undefined` when
 *  it belongs to another table: then the condition says nothing about the row (all outcomes possible). Parameters
 *  and constants become operands in `registry`. */
function compileCondition(node: Node, resolve: (columnRef: Node) => Column | undefined, registry: Operands): Condition {
  const scalar = (n: Node, comparison: Comparison = {}) => valueSource(n, resolve, registry, comparison)
  if (node.BoolExpr) {
    const { boolop, args } = node.BoolExpr
    const parts = (args as Node[]).map((a) => compileCondition(a, resolve, registry))
    if (boolop === 'NOT_EXPR') {
      const [part] = parts
      assert(part)
      return (row, operands) => not(part(row, operands))
    }
    return boolop === 'AND_EXPR' ? allOf(parts) : anyOf(parts)
  }
  if (node.A_Const) {
    const constant = node.A_Const
    if (constant.boolval !== undefined) return () => (constant.boolval.boolval ? TRUE : FALSE)
    return ALWAYS
  }
  if (node.NullTest) {
    const source = scalar(node.NullTest.arg, { form: 'nullness' })
    const isNull = node.NullTest.nulltesttype === 'IS_NULL'
    return (row, operands) => {
      const value = read(source, row, operands)
      if (value === undefined) return TRUE | FALSE
      return (value === null) === isNull ? TRUE : FALSE
    }
  }
  if (node.BooleanTest) {
    const inner = compileCondition(node.BooleanTest.arg, resolve, registry)
    const test = booleanTest(node.BooleanTest.booltesttype)
    return (row, operands) => mapTruth(inner(row, operands), test)
  }
  if (node.ColumnRef) {
    const column = resolve(node)
    const falsy = column && FALSY[column.category]
    if (!falsy) return ALWAYS
    return (row) => {
      const value = row[column.name]
      if (value === undefined) return ALWAYS(row, [])
      if (value === null) return NULL
      const order = compareValues(value, falsy, column)
      if (order === undefined) return TRUE | FALSE
      return order === 0 ? FALSE : TRUE
    }
  }
  if (node.A_Expr?.lexpr?.RowExpr) {
    const columns = byColumn(node)
    return columns === node ? ALWAYS : compileCondition(columns, resolve, registry)
  }
  if (node.A_Expr) return compileExpression(node.A_Expr, scalar, registry.dialect.likeEscape)
  return ALWAYS
}

/** The one value a column that is a condition itself is false for, by category: SQLite takes a number as one. */
const FALSY: Record<string, string> = { B: 'false', N: '0' }

function compileExpression(
  expr: Node,
  scalar: (n: Node, comparison?: Comparison) => ValueSource,
  likeEscape: string | undefined,
): Condition {
  const [operator] = names(expr.name)
  assert(operator !== undefined)
  const left = scalar(expr.lexpr)
  // An operand compared with a column is read as the column's type.
  const as = typeOf(left)
  switch (expr.kind) {
    // Checked before the operands are registered: one cast to the column's type may not parse (`data ? 'key'`), failing
    // the query that evaluates them all.
    case 'AEXPR_OP': {
      if (!COMPARISONS[operator]) return ALWAYS
      const right = scalar(expr.rexpr, { as })
      const leftOperand = typeOf(right) ? scalar(expr.lexpr, { as: typeOf(right) }) : left
      return comparison(operator, leftOperand, right)
    }
    case 'AEXPR_DISTINCT':
    case 'AEXPR_NOT_DISTINCT': {
      const right = scalar(expr.rexpr, { as })
      const leftOperand = typeOf(right) ? scalar(expr.lexpr, { as: typeOf(right) }) : left
      const distinct = expr.kind === 'AEXPR_DISTINCT'
      const equals = comparison('=', leftOperand, right)
      return (row, operands) => {
        const a = read(leftOperand, row, operands)
        const b = read(right, row, operands)
        // Never `NULL`: two `NULL`s aren't distinct, and a `NULL` is distinct from any other value.
        if (a === undefined || b === undefined) return TRUE | FALSE
        if (a === null || b === null) return (a === b) !== distinct ? TRUE : FALSE
        const equal = equals(row, operands)
        return distinct ? not(equal) : equal
      }
    }
    case 'AEXPR_IN': {
      const list = (expr.rexpr.List?.items ?? []) as Node[]
      const any = anyOf(list.map((item) => comparison('=', left, scalar(item, { as }))))
      return operator === '=' ? any : (row, operands) => not(any(row, operands))
    }
    case 'AEXPR_OP_ANY':
    case 'AEXPR_OP_ALL': {
      if (!COMPARISONS[operator]) return ALWAYS
      const isAny = expr.kind === 'AEXPR_OP_ANY'
      const items = arrayItems(expr.rexpr)
      if (items) {
        const parts = items.map((item) => comparison(operator, left, scalar(item, { as })))
        return isAny ? anyOf(parts) : allOf(parts)
      }
      const right = scalar(expr.rexpr, { as, form: 'list' })
      if (right.kind !== 'operand') return ALWAYS
      return (row, operands) => {
        const list = operands[right.index]
        const value = read(left, row, operands)
        // `ANY` and `ALL` of a `NULL` array are `NULL`.
        if (list === null) return NULL
        if (!Array.isArray(list) || !as) return ALWAYS(row, operands)
        const parts = list.map((item) => truthOf(operator, value, item, as))
        return parts.reduce((acc, t) => (isAny ? or : and)(acc, t), isAny ? FALSE : TRUE)
      }
    }
    case 'AEXPR_BETWEEN':
    case 'AEXPR_NOT_BETWEEN':
    case 'AEXPR_BETWEEN_SYM':
    case 'AEXPR_NOT_BETWEEN_SYM': {
      const [low, high] = (expr.rexpr.List.items as Node[]).map((bound) => scalar(bound, { as }))
      const within = (from: ValueSource, to: ValueSource): Condition => {
        const atLeast = comparison('>=', left, from)
        const atMost = comparison('<=', left, to)
        return (row, operands) => and(atLeast(row, operands), atMost(row, operands))
      }
      const symmetric = expr.kind.endsWith('_SYM')
      assert(low)
      assert(high)
      const forward = within(low, high)
      const backward = within(high, low)
      const between: Condition = (row, operands) =>
        symmetric ? or(forward(row, operands), backward(row, operands)) : forward(row, operands)
      return expr.kind.startsWith('AEXPR_BETWEEN') ? between : (row, operands) => not(between(row, operands))
    }
    case 'AEXPR_LIKE':
    case 'AEXPR_ILIKE':
      return like(left, scalar(expr.rexpr, { form: 'pattern' }), {
        caseInsensitive: expr.kind === 'AEXPR_ILIKE',
        negated: operator.startsWith('!'),
        escape: likeEscape,
      })
    default:
      return ALWAYS
  }
}

/** The elements of `ARRAY[…]`, when each is an operand of one kind: as an `IN` list, each compares with the column as
 *  the array's element type does. Elements of several types make the array of a type they're cast to, which may
 *  compare as another type than each element (`ARRAY[1, 2.5]` is a `numeric[]`). */
function arrayItems(node: Node): Node[] | undefined {
  const elements = node.A_ArrayExpr?.elements as Node[] | undefined
  if (!elements?.every(isOperand)) return undefined
  const kinds = new Set(elements.filter((e) => !e.A_Const?.isnull).map(operandKind))
  return kinds.size <= 1 ? elements : undefined
}

/** A typed operand's type as written, or `untyped` for a parameter or a quoted constant. */
function operandKind(node: Node): string {
  if (node.TypeCast) return JSON.stringify([names(node.TypeCast.typeName.names), node.TypeCast.typeName.arrayBounds])
  if (node.ParamRef || node.A_Const.sval) return 'untyped'
  const kind = Object.keys(node.A_Const).find((key) => key !== 'location')
  assert(kind !== undefined)
  return kind
}

/** `column IN (values)` built from values the matcher derived itself. */
function inListCondition(column: Column, values: ValueSource[]): Condition {
  const source: ValueSource = { kind: 'column', column }
  return anyOf(values.map((v) => comparison('=', source, v)))
}

function allOf(conditions: Condition[]): Condition {
  const [first, ...rest] = conditions
  if (!first) return ALWAYS
  if (rest.length === 0) return first
  return (row, operands) => conditions.reduce((acc, condition) => and(acc, condition(row, operands)), TRUE)
}

function anyOf(conditions: Condition[]): Condition {
  return (row, operands) => conditions.reduce((acc, condition) => or(acc, condition(row, operands)), FALSE)
}

function mayBeTrue(truth: Truth): boolean {
  return (truth & TRUE) !== 0
}

function isTrue(truth: Truth): boolean {
  return truth === TRUE
}

// ── Values ──

function valueSource(
  node: Node,
  resolve: (columnRef: Node) => Column | undefined,
  registry: Operands,
  comparison: Comparison,
): ValueSource {
  if (node.ColumnRef) {
    const column = resolve(node)
    return column ? { kind: 'column', column } : { kind: 'unknown' }
  }
  const member = node.A_Expr?.kind === 'AEXPR_OP' && names(node.A_Expr.name)[0] === '->>' ? node.A_Expr : undefined
  if (member?.lexpr.ColumnRef && typeof member.rexpr.A_Const?.sval?.sval === 'string') {
    const column = resolve(member.lexpr)
    if (column && isJson(column)) return { kind: 'member', column, key: member.rexpr.A_Const.sval.sval }
  }
  // A cast of a column changes how it compares.
  if (node.TypeCast && !isOperand(node)) return { kind: 'unknown' }
  const index = registry.of(node, comparison)
  return index === undefined ? { kind: 'unknown' } : { kind: 'operand', index }
}

/** The type of a value of the row: a column's, or `text` for a `json` member's. */
function typeOf(source: ValueSource): Column | undefined {
  return source.kind === 'column' ? source.column : source.kind === 'member' ? MEMBER_TEXT : undefined
}

/** `undefined`: unknown. */
function read(source: ValueSource, row: Row, operands: readonly OperandValue[]): string | null | undefined {
  switch (source.kind) {
    case 'column':
      return row[source.column.name]
    case 'member': {
      const text = row[source.column.name]
      return typeof text === 'string' ? memberText(text, source.key) : text
    }
    case 'operand': {
      const value = operands[source.index]
      return typeof value === 'string' || value === null ? value : undefined
    }
    case 'unknown':
      return undefined
  }
}

// ── Comparisons ──

/** Whether `order`, of a value compared with another, satisfies `operator`, one of `COMPARISONS`. */
function satisfies(operator: string, order: -1 | 0 | 1): boolean {
  const comparison = COMPARISONS[operator]
  assert(comparison)
  return comparison(order)
}

const COMPARISONS: Record<string, (c: -1 | 0 | 1) => boolean> = {
  '=': (c) => c === 0,
  '<>': (c) => c !== 0,
  '!=': (c) => c !== 0,
  '<': (c) => c < 0,
  '<=': (c) => c <= 0,
  '>': (c) => c > 0,
  '>=': (c) => c >= 0,
}

/** The comparisons that tell only whether two values are equal. */
const EQUALITIES = new Set(['=', '<>', '!='])

function comparison(operator: string, left: ValueSource, right: ValueSource): Condition {
  // Two columns of different types: the type to compare as isn't known.
  const [x, y] = [typeOf(left), typeOf(right)]
  const as = x && y && x.type !== y.type ? undefined : (x ?? y)
  return (row, operands) => truthOf(operator, read(left, row, operands), read(right, row, operands), as)
}

/** `a operator b`, both in Postgres's text form, compared as values of `column` (`undefined`: unknown). */
function truthOf(
  operator: string,
  a: string | null | undefined,
  b: string | null | undefined,
  column: Column | undefined,
): Truth {
  if (a === undefined || b === undefined) return TRUE | FALSE | NULL
  if (a === null || b === null) return NULL
  if (!column) return TRUE | FALSE
  const order = compareValues(a, b, column)
  if (order !== undefined) return satisfies(operator, order) ? TRUE : FALSE
  // Values of a type whose text is canonical differ when their texts do, in whatever order they sort.
  if (a !== b && hasCanonicalText(column) && EQUALITIES.has(operator)) return operator === '=' ? FALSE : TRUE
  return TRUE | FALSE
}

const ASCII = /^[\x00-\x7f]*$/

function like(
  left: ValueSource,
  pattern: ValueSource,
  { caseInsensitive, negated, escape }: { caseInsensitive: boolean; negated: boolean; escape: string | undefined },
): Condition {
  const column = typeOf(left)
  // JavaScript folds `I` as every locale but these does.
  const dotlessI = caseInsensitive && 'column' in left && left.column.dotlessI === true
  return (row, operands) => {
    const value = read(left, row, operands)
    const text = read(pattern, row, operands)
    if (value === undefined || text === undefined) return TRUE | FALSE | NULL
    if (value === null || text === null) return NULL
    if (!column || !likeable(column)) return TRUE | FALSE
    // Case folding beyond ASCII depends on the database's locale.
    if (caseInsensitive && (!ASCII.test(value) || !ASCII.test(text))) return TRUE | FALSE
    // A pattern sees a `char(n)` value padded to its length.
    const padded = column.charLength === undefined ? value : padTo(value, column.charLength)
    const [subject, searched] = dotlessI ? [withDotlessI(padded), withDotlessI(text)] : [padded, text]
    const matches = likeToRegExp(searched, caseInsensitive, escape).test(subject)
    return matches !== negated ? TRUE : FALSE
  }
}

/** `text` with each `I` in its Turkish lower case (`Column.dotlessI`). */
function withDotlessI(text: string): string {
  return text.replaceAll('I', 'ı')
}

/** `value` with spaces after it up to `length` characters. */
function padTo(value: string, length: number): string {
  return value + ' '.repeat(Math.max(0, length - [...value].length))
}

function likeToRegExp(pattern: string, caseInsensitive: boolean, escape: string | undefined): RegExp {
  let source = ''
  for (let i = 0; i < pattern.length; i++) {
    const c = pattern.charAt(i)
    if (c === escape && i + 1 < pattern.length) source += escapeRegExp(pattern.charAt(++i))
    else if (c === '%') source += '[\\s\\S]*'
    else if (c === '_') source += '[\\s\\S]'
    else source += escapeRegExp(c)
  }
  return new RegExp(`^${source}$`, caseInsensitive ? 'iu' : 'u')
}

function escapeRegExp(c: string): string {
  return c.replace(/[.*+?^${}()|[\]\\/]/g, '\\$&')
}

// ── Three-valued logic over sets of outcomes ──

function and(a: Truth, b: Truth): Truth {
  return combine(a, b, (x, y) => (x === FALSE || y === FALSE ? FALSE : x === NULL || y === NULL ? NULL : TRUE))
}

function or(a: Truth, b: Truth): Truth {
  return combine(a, b, (x, y) => (x === TRUE || y === TRUE ? TRUE : x === NULL || y === NULL ? NULL : FALSE))
}

function not(a: Truth): Truth {
  return mapTruth(a, (x) => (x === TRUE ? FALSE : x === FALSE ? TRUE : NULL))
}

function combine(a: Truth, b: Truth, op: (x: number, y: number) => number): Truth {
  let result = 0
  for (const x of [TRUE, FALSE, NULL]) {
    if (!(a & x)) continue
    for (const y of [TRUE, FALSE, NULL]) if (b & y) result |= op(x, y)
  }
  return result
}

function mapTruth(a: Truth, op: (x: number) => number): Truth {
  let result = 0
  for (const x of [TRUE, FALSE, NULL]) if (a & x) result |= op(x)
  return result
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
