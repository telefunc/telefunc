export { POSTGRES }

import type { Catalog, Column } from '../../core/catalog.js'
import type { Comparison, Dialect } from '../../core/dialect.js'
import { namesOf, type Node } from '../../core/tree.js'
import { isOneFamily } from '../../core/types.js'
import { assert } from '../../util/assert.js'
import { itemsOf } from './arrays.js'
import { POSTGRES_FUNCTIONS, postgresCollate } from './functions.js'
import { fromClauseAt, parenthesizedAt, renumberParams, spliceBytes, statementEnd, topLevelFrom } from './sql.js'

/** Postgres's SQL, read with libpg-query's scanner: offsets are UTF-8 byte offsets. */
const POSTGRES: Dialect = {
  topLevelFrom,
  fromClauseAt,
  parenthesizedAt,
  statementEnd,
  insertAt: spliceBytes,
  bindParams: renumberParams,
  param: (number) => `$${number}`,
  likeEscape: '\\',
  likeVariesByConnection: false,
  usingTakesFirst: false,
  functions: POSTGRES_FUNCTIONS,
  itemsOf,
  collate: postgresCollate,
  text: (expression) => `${expression}::text`,
  jsonArray: (expressions) => `to_json(ARRAY[${expressions.join(', ')}])::text`,
  jsonAgg: (expression) => `coalesce(to_json(array_agg(${expression})), '[]')::text`,
  operand: postgresOperand,
  isText: isPostgresText,
}

/** `Dialect.operand()` on Postgres: the operand as the comparison casts it. */
function postgresOperand(
  expression: string,
  node: Node,
  comparison: Comparison,
  catalog: Pick<Catalog, 'domainBases' | 'sessionFunctions'>,
): string | undefined {
  const { as, form } = comparison
  if (form === 'nullness') return `CASE WHEN (${expression}) IS NULL THEN NULL ELSE '' END`
  if (form === 'pattern') return `(${expression})::text`
  const type = typeOf(node, catalog)
  if (form === 'list') {
    if (type && as && !isTypeOf(type, as, 1, catalog)) return undefined
    let array: string
    if (type) array = `(${expression})`
    else if (as) array = `(${expression})::${as.sqlType}[]`
    else return undefined
    // Each element's text form, cast or not; a `NULL` array gives no row: `NULL`.
    const texts = 'to_json(array(SELECT "v"::text FROM unnest("a") AS "v"))::text'
    return `(SELECT ${texts} FROM (SELECT ${array} AS "a") AS "l" WHERE "a" IS NOT NULL)`
  }
  if (type && (!as || isTypeOf(type, as, 0, catalog))) return `(${expression})::text`
  if (!as || (type && !convertsTo(type, as))) return undefined
  return `((${expression})::${as.sqlType})::text`
}

/** The types Postgres converts to one of a column's type to compare them, by that type. */
const CONVERTED: Record<string, ReadonlySet<string>> = {
  float8: new Set(['int2', 'int4', 'int8', 'numeric', 'float4']),
  timestamp: new Set(['date']),
  timestamptz: new Set(['date', 'timestamp']),
}

function convertsTo({ names, dimensions }: OperandType, { base: [schema, name] }: Pick<Column, 'base'>): boolean {
  const own = names.at(-1)
  const isBuiltIn = names.length === 1 || names[0] === 'pg_catalog'
  if (own === undefined || !isBuiltIn || dimensions > 0 || schema !== 'pg_catalog') return false
  return CONVERTED[name]?.has(own) ?? false
}

type OperandType = { names: string[]; dimensions: number }

/** `Dialect.isText()` on Postgres. */
function isPostgresText(node: Node, catalog: Pick<Catalog, 'sessionFunctions'>): boolean {
  const type = typeOf(node, catalog)
  return type?.names.at(-1) === 'text' && type.dimensions === 0
}

/** The type of a cast, of a number or boolean constant, or of a value of the session's, as Postgres reads it;
 *  `undefined` for an untyped operand, or an `ARRAY[…]` of them, which takes the type of what it's compared with. */
function typeOf(node: Node, catalog: Pick<Catalog, 'sessionFunctions'>): OperandType | undefined {
  if (node.TypeCast) {
    const { names: typeNames, arrayBounds } = node.TypeCast.typeName
    return { names: namesOf(typeNames), dimensions: (arrayBounds ?? []).length }
  }
  if (node.SQLValueFunction) return { names: ['name'], dimensions: 0 }
  if (node.FuncCall) {
    const name = namesOf(node.FuncCall.funcname).at(-1) ?? ''
    return { names: [...(catalog.sessionFunctions?.get(name) ?? ['text'])], dimensions: 0 }
  }
  if (node.A_Expr && namesOf(node.A_Expr.name)[0] === '->>') return { names: ['text'], dimensions: 0 }
  // `COALESCE`, `NULLIF` and `->` give the type of their first typed value.
  const parts = (node.CoalesceExpr?.args ?? [node.A_Expr?.lexpr].filter(Boolean)) as Node[]
  for (const part of parts) {
    const type = typeOf(part, catalog)
    if (type) return type
  }
  const constant = node.A_Const
  if (constant?.ival) return { names: ['int4'], dimensions: 0 }
  if (constant?.boolval) return { names: ['bool'], dimensions: 0 }
  if (!constant?.fval) return undefined
  // A whole number too large for an `integer` is a `bigint` while it fits one.
  if (isBigint(constant.fval.fval)) return { names: ['int8'], dimensions: 0 }
  return { names: ['numeric'], dimensions: 0 }
}

/** Whether `type` is `as`'s type (an array of it, for `dimensions` 1), both after domains. An unqualified name is taken
 *  as the type of that name in any schema. */
function isTypeOf(
  type: OperandType,
  as: Pick<Column, 'base'>,
  dimensions: number,
  catalog: Pick<Catalog, 'domainBases'>,
): boolean {
  const [schema, name] = as.base
  if (type.dimensions !== dimensions) return false
  const bases = catalog.domainBases(type.names)
  if (bases.length > 0) return bases.every((base) => base[0] === schema && base[1] === name)
  if (type.names.length > 2 || (type.names.length === 2 && type.names[0] !== schema)) return false
  const own = type.names.at(-1)
  assert(own !== undefined)
  return isOneFamily([schema, own], as.base)
}

const BIGINT_MAX = BigInt('9223372036854775807')
const INTEGER = /^-?\d+$/

function isBigint(text: string): boolean {
  return INTEGER.test(text) && BigInt(text) >= -BIGINT_MAX - BigInt(1) && BigInt(text) <= BIGINT_MAX
}
