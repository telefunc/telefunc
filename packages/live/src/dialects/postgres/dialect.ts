export { POSTGRES }

import type { Catalog, Column } from '../../core/catalog.js'
import type { Comparison, Dialect } from '../../core/dialect.js'
import { names, type Node } from '../../core/tree.js'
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
  functions: POSTGRES_FUNCTIONS,
  itemsOf,
  collate: postgresCollate,
  text: (expression) => `${expression}::text`,
  jsonArray: (expressions) => `to_json(ARRAY[${expressions.join(', ')}])::text`,
  jsonAgg: (expression) => `coalesce(to_json(array_agg(${expression})), '[]')::text`,
  operand: postgresOperand,
}

/** `Dialect.operand()` on Postgres: the operand as the comparison casts it. */
function postgresOperand(
  expression: string,
  node: Node,
  comparison: Comparison,
  catalog: Pick<Catalog, 'domainBases'>,
): string | undefined {
  const { as, form } = comparison
  if (form === 'nullness') return `CASE WHEN (${expression}) IS NULL THEN NULL ELSE '' END`
  if (form === 'pattern') return `(${expression})::text`
  const type = typeOf(node)
  if (form === 'list') {
    if (type && as && !isTypeOf(type, as, 1, catalog)) return undefined
    let array: string
    if (type) array = `(${expression})`
    else if (as) array = `(${expression})::${as.sqlType}[]`
    else return undefined
    // Each element's text form, cast or not; a `NULL` array gives no row: `NULL`.
    return `(SELECT to_json(array(SELECT "v"::text FROM unnest("a") AS "v"))::text FROM (SELECT ${array} AS "a") AS "l" WHERE "a" IS NOT NULL)`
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

/** The type of a cast, or of a number or boolean constant, as Postgres reads it; `undefined` for an untyped operand,
 *  which takes the type of what it's compared with. */
function typeOf(node: Node): OperandType | undefined {
  if (node.TypeCast) {
    const { names: typeNames, arrayBounds } = node.TypeCast.typeName
    return { names: names(typeNames), dimensions: (arrayBounds ?? []).length }
  }
  // Its elements are read as those of what it's compared with.
  const constant = node.A_Const
  if (constant?.ival) return { names: ['int4'], dimensions: 0 }
  if (constant?.boolval) return { names: ['bool'], dimensions: 0 }
  // A whole number too large for an `integer` is a `bigint` while it fits one.
  if (constant?.fval) return { names: [isBigint(constant.fval.fval) ? 'int8' : 'numeric'], dimensions: 0 }
  return undefined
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
