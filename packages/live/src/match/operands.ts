export { Operands, operandValues, isOperand, isConstant }
export type { Operand, OperandValue }

import type { Catalog } from '../core/catalog.js'
import type { Comparison, Dialect } from '../core/dialect.js'
import { names, quote, sqlString, type Node } from '../core/tree.js'

/**
 * A parameter or constant a predicate compares a column with, casts included. Its value is the one Postgres gives it:
 * the same text can be several values (`'{A0EE…}'` and `'a0ee…'` are one `uuid`, `'ab  '` and `'ab'` one `char(4)`,
 * `$1::varchar(3)` cuts its parameter short), so the read asks Postgres, once, for each operand's text form.
 */
type Operand = {
  /** As written: what a query of ours compares a column with. */
  expression: string
  /** Its value in Postgres's text form, coerced as the comparison coerces it; for `= ANY(…)`, a JSON array of its
   *  elements' (`NULL` for a `NULL` array). */
  evaluated: string
  list: boolean
}

/** An operand's value as Postgres gave it: its text, `null`, or for `= ANY(…)` the values listed (`null` for a `NULL`
 *  array); `undefined` while unknown. */
type OperandValue = string | null | readonly (string | null)[] | undefined

type OperandCatalog = Pick<Catalog, 'domainBases' | 'dialect' | 'functions' | 'constants'>

/** The operands of one statement, each once. */
class Operands {
  readonly list: Operand[] = []
  /** Whether a value may differ on another connection: a `LIKE` pattern's (`Dialect.likeVariesByConnection`). */
  private perConnection = false
  readonly catalog: OperandCatalog

  constructor(catalog: OperandCatalog) {
    this.catalog = catalog
  }

  /** How the statement's SQL reads. */
  get dialect(): Dialect {
    return this.catalog.dialect
  }

  /** The index of `node` as an operand compared as `comparison` says, or `undefined` when Postgres can't evaluate it
   *  alone (it reads a column, calls a function, or its type isn't known) or it's compared as another type. */
  of(node: Node, comparison: Comparison): number | undefined {
    const { dialect } = this.catalog
    const expression = sqlOf(node, dialect.param)
    if (expression === undefined) return undefined
    const evaluated = dialect.operand(expression, node, comparison, this.catalog)
    if (evaluated === undefined) return undefined
    if (comparison.form === 'pattern' && dialect.likeVariesByConnection) this.perConnection = true
    const known = this.list.findIndex((operand) => operand.evaluated === evaluated)
    if (known !== -1) return known
    return this.list.push({ expression, evaluated, list: comparison.form === 'list' }) - 1
  }

  /** The query giving every operand's value, with the read's parameters at `params`. */
  query(): { text: string; params: number[]; perConnection: boolean } | undefined {
    if (this.list.length === 0) return undefined
    const query = this.catalog.dialect.bindParams(`SELECT ${this.list.map((operand) => operand.evaluated).join(', ')}`)
    return { ...query, perConnection: this.perConnection }
  }
}

/** The operands' values from the row `Operands.query()` returned; `undefined` when it isn't one it returns. */
function operandValues(operands: Operand[], row: readonly (string | null)[]): OperandValue[] | undefined {
  if (row.length !== operands.length) return undefined
  try {
    return operands.map((operand, i) => {
      const value = row[i]
      return operand.list && typeof value === 'string' ? (JSON.parse(value) as (string | null)[]) : value
    })
  } catch {
    return undefined
  }
}

/** A parameter or constant, under casts or not. */
function isOperand(node: Node): boolean {
  if (node.TypeCast) return isOperand(node.TypeCast.arg)
  return Boolean(node.ParamRef ?? node.A_Const)
}

/** An operand, or an `ARRAY[…]` of them, cast or not: its value is the same for every row. */
function isConstant(node: Node): boolean {
  if (node.TypeCast) return isConstant(node.TypeCast.arg)
  return isOperand(node) || Boolean(node.A_ArrayExpr?.elements?.every(isOperand))
}

/** `node` as SQL, when it's a parameter, a constant, an `ARRAY[…]` or a cast of one; `param` names a parameter. Printed here for both
 *  dialects, not by a Postgres deparser (pgsql-deparser): a SQLite statement's tree is lowered into Postgres's nodes,
 *  which a deparser prints as Postgres's SQL (`$1`, `::type`), not SQLite's (`?1`). */
function sqlOf(node: Node, param: (number: number) => string): string | undefined {
  if (node.ParamRef) return param(node.ParamRef.number)
  if (node.A_Const) return constantSql(node.A_Const)
  if (node.A_ArrayExpr) {
    const elements = (node.A_ArrayExpr.elements as Node[]).map((element) => sqlOf(element, param))
    return elements.includes(undefined) ? undefined : `ARRAY[${elements.join(', ')}]`
  }
  if (!node.TypeCast) return undefined
  const value = sqlOf(node.TypeCast.arg, param)
  const type = typeSql(node.TypeCast.typeName)
  return value === undefined || type === undefined ? undefined : `(${value})::${type}`
}

function constantSql(constant: Node): string | undefined {
  if (constant.isnull) return 'NULL'
  if (constant.ival) return String(constant.ival.ival ?? 0)
  if (constant.fval) return constant.fval.fval
  if (constant.boolval) return constant.boolval.boolval ? 'TRUE' : 'FALSE'
  if (constant.sval) return sqlString(constant.sval.sval ?? '')
  return undefined
}

function typeSql(type: Node): string | undefined {
  if (type.setof || type.pct_type) return undefined
  const name = names(type.names)
  const modifiers = (type.typmods ?? []) as Node[]
  // An interval's modifiers name its fields, which a type name can't spell back.
  if (modifiers.length > 0 && name.at(-1) === 'interval') return undefined
  if (modifiers.some((m) => !m.A_Const?.ival)) return undefined
  const spelled = modifiers.length > 0 ? `(${modifiers.map((m) => m.A_Const.ival.ival ?? 0).join(', ')})` : ''
  return `${name.map(quote).join('.')}${spelled}${'[]'.repeat((type.arrayBounds ?? []).length)}`
}
