export { Operands, operandValues }
export type { Operand, OperandValue }

import type { Catalog } from '../core/catalog.js'
import type { Comparison, Dialect } from '../core/dialect.js'
import { namesOf, quote, sqlString, type Node } from '../core/tree.js'

/**
 * A parameter, a constant or a value of the session's a predicate compares a column with, casts included. Its value is
 * the one Postgres gives it: the same text can be several values (`'{A0EE…}'` and `'a0ee…'` are one `uuid`, `'ab  '` and
 * `'ab'` one `char(4)`, `$1::varchar(3)` cuts its parameter short), so the read asks Postgres, once, for each operand's
 * text form.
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

type OperandCatalog = Pick<Catalog, 'domainBases' | 'dialect' | 'functions' | 'constants' | 'sessionFunctions'>

/** The operands of one statement, each once. */
class Operands {
  readonly list: Operand[]
  /** Whether a value may differ on another connection: a `LIKE` pattern's (`Dialect.likeVariesByConnection`). */
  private perConnection = false
  readonly catalog: OperandCatalog
  /** SQL that must hold for these to be evaluated. */
  private readonly condition: string | undefined

  constructor(catalog: OperandCatalog, list: Operand[] = [], condition?: string) {
    this.catalog = catalog
    this.list = list
    this.condition = condition
  }

  /** The same operands, those added here evaluated only where `condition` holds, SQL without parameters: `NULL`
   *  elsewhere. */
  where(condition: string): Operands {
    return new Operands(this.catalog, this.list, condition)
  }

  /** How the statement's SQL reads. */
  get dialect(): Dialect {
    return this.catalog.dialect
  }

  /** The index of `node` as an operand compared as `comparison` says, or `undefined` when Postgres can't evaluate it
   *  alone (it reads a column, or its type isn't known) or it's compared as another type. */
  of(node: Node, comparison: Comparison): number | undefined {
    const { dialect } = this.catalog
    const expression = sqlOf(node, dialect.param)
    if (expression === undefined) return undefined
    const evaluated = dialect.operand(expression, node, comparison, this.catalog)
    if (evaluated === undefined) return undefined
    if (comparison.form === 'pattern' && dialect.likeVariesByConnection) this.perConnection = true
    return this.add({ expression, evaluated, list: comparison.form === 'list' })
  }

  /** The index of the value of `expression`, SQL without parameters. */
  asked(expression: string): number {
    return this.add({ expression, evaluated: this.dialect.text(expression), list: false })
  }

  private add({ expression, evaluated, list }: Operand): number {
    const asked = this.condition === undefined ? evaluated : `CASE WHEN ${this.condition} THEN ${evaluated} END`
    const known = this.list.findIndex((operand) => operand.evaluated === asked)
    if (known !== -1) return known
    return this.list.push({ expression, evaluated: asked, list }) - 1
  }

  /** A parameter, a constant or a value of the session's, under casts or not. */
  isOperand(node: Node): boolean {
    if (node.TypeCast) return this.isOperand(node.TypeCast.arg)
    return Boolean(node.ParamRef ?? node.A_Const) || this.isOfSession(node)
  }

  /** An operand, or an `ARRAY[…]` of them, cast or not: its value is the same for every row. */
  isConstant(node: Node): boolean {
    if (node.TypeCast) return this.isConstant(node.TypeCast.arg)
    return (
      this.isOperand(node) || Boolean(node.A_ArrayExpr?.elements?.every((element: Node) => this.isOperand(element)))
    )
  }

  /** Whether an operand is a `text` as written. */
  isText(node: Node): boolean {
    return this.dialect.isText?.(node, this.catalog) ?? false
  }

  /** Whether the session's settings or role decide `node`'s value: `current_setting(…)`, `CURRENT_USER`, a call of one of
   *  `Catalog.sessionFunctions`, or a value of one of those and operands. */
  private isOfSession(node: Node): boolean {
    if (node.TypeCast) return this.isOfSession(node.TypeCast.arg)
    if (node.SQLValueFunction) return ROLE_NAMES.has(node.SQLValueFunction.op)
    if (node.FuncCall) {
      const { funcname, args = [], over, func_variadic } = node.FuncCall
      const name = namesOf(funcname).at(-1) ?? ''
      const reads = name === 'current_setting' || this.catalog.sessionFunctions?.has(name)
      return Boolean(reads && !over && !func_variadic) && args.every((arg: Node) => this.isOperand(arg))
    }
    const parts = partsOf(node)
    return parts.every((part) => this.isOperand(part)) && parts.some((part) => this.isOfSession(part))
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

/** The names of the session's role, as SQL writes them. */
const ROLE_NAMES = new Map([
  ['SVFOP_CURRENT_ROLE', 'CURRENT_ROLE'],
  ['SVFOP_CURRENT_USER', 'CURRENT_USER'],
  ['SVFOP_USER', 'USER'],
  ['SVFOP_SESSION_USER', 'SESSION_USER'],
])

/** The operators reading a member of a JSON value. */
const JSON_MEMBERS = new Set(['->', '->>'])

/** What `COALESCE`, `NULLIF`, `->` or `->>` computes its value of; none for another node. */
function partsOf(node: Node): Node[] {
  if (node.CoalesceExpr) return node.CoalesceExpr.args
  const { kind, name, lexpr, rexpr } = node.A_Expr ?? {}
  const isMember = kind === 'AEXPR_OP' && JSON_MEMBERS.has(namesOf(name)[0] ?? '')
  return kind === 'AEXPR_NULLIF' || isMember ? [lexpr, rexpr] : []
}

/** `node` as SQL, when it's one of `Operands.isConstant()`; `param` names a parameter. Printed here for both dialects, not
 *  by a Postgres deparser (pgsql-deparser): a SQLite statement's tree is lowered into Postgres's nodes, which a deparser
 *  prints as Postgres's SQL (`$1`, `::type`), not SQLite's (`?1`). */
function sqlOf(node: Node, param: (number: number) => string): string | undefined {
  if (node.ParamRef) return param(node.ParamRef.number)
  if (node.A_Const) return constantSql(node.A_Const)
  if (node.SQLValueFunction) return ROLE_NAMES.get(node.SQLValueFunction.op)
  if (node.A_ArrayExpr) return listSql(node.A_ArrayExpr.elements, param, (list) => `ARRAY[${list}]`)
  if (node.FuncCall) {
    const { funcname, args } = node.FuncCall
    return listSql(args, param, (list) => `${namesOf(funcname).map(quote).join('.')}(${list})`)
  }
  if (node.CoalesceExpr) return listSql(node.CoalesceExpr.args, param, (list) => `COALESCE(${list})`)
  if (node.A_Expr?.kind === 'AEXPR_NULLIF') return listSql(partsOf(node), param, (list) => `NULLIF(${list})`)
  if (node.A_Expr) {
    const [value, member] = partsOf(node).map((part) => sqlOf(part, param))
    if (value === undefined || member === undefined) return undefined
    return `(${value} ${namesOf(node.A_Expr.name)[0]} ${member})`
  }
  if (!node.TypeCast) return undefined
  const value = sqlOf(node.TypeCast.arg, param)
  const type = typeSql(node.TypeCast.typeName)
  return value === undefined || type === undefined ? undefined : `(${value})::${type}`
}

/** `nodes` as a list in SQL, in what `around` puts around it; `undefined` when one can't be printed. */
function listSql(
  nodes: Node[] = [],
  param: (number: number) => string,
  around: (list: string) => string,
): string | undefined {
  const printed = nodes.map((node) => sqlOf(node, param))
  return printed.includes(undefined) ? undefined : around(printed.join(', '))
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
  const name = namesOf(type.names)
  const modifiers = (type.typmods ?? []) as Node[]
  // An interval's modifiers name its fields, which a type name can't spell back.
  if (modifiers.length > 0 && name.at(-1) === 'interval') return undefined
  if (modifiers.some((m) => !m.A_Const?.ival)) return undefined
  const spelled = modifiers.length > 0 ? `(${modifiers.map((m) => m.A_Const.ival.ival ?? 0).join(', ')})` : ''
  return `${name.map(quote).join('.')}${spelled}${'[]'.repeat((type.arrayBounds ?? []).length)}`
}
