export { resultOf, growSeeds, rowKey }
export { wasInResult, mayHavePartner, inResult, surelyInResult }
export type { Result }

import { getOrCreate } from 'telefunc/__internal'
import type { Column } from '../core/catalog.js'
import { keyOf, paramText, tupleKey, valueKey, type HiddenValue } from '../core/types.js'
import type { Row } from '../core/vocabulary.js'
import { SEED_LIMIT } from './instrument.js'
import type { OperandValue } from './operands.js'
import type { Alias, Bound, Join, ReadShape, SortKey, TopAlias } from './readShape.js'
import { readValue } from './values.js'

/** What the read returned, as far as the matcher needs it. */
type Result = {
  /** The page is full: a row sorting after its last row can't enter. */
  full: boolean
  /** The limit may have left rows out: the page is full, or its limit's value isn't known. */
  cut: boolean
  /** The offset may have skipped rows: its value isn't known to be 0. */
  skipped: boolean
  /** A hidden column's canonical keys of its values, `null` for a `NULL`; `undefined` entries can't be keyed. Keyed
   *  when a change first asks: most results are replaced by a refetch before any change does. */
  values(hidden: number): Set<string | null | undefined>
  first: HiddenValue[] | undefined
  last: HiddenValue[] | undefined
  /** Per join seed: the keys of its values, plus those of matching rows written since; `undefined`: unknown. */
  seeds: Map<number, Set<string | undefined> | undefined>
  /** Per `EXISTS` count: how many rows it found for each outer row, by correlation key; it only goes down (a row
   *  counted twice, a change seen twice, can only make it reach 0 early). */
  counts: Map<number, Map<string | undefined, number>>
  /** For a `SELECT DISTINCT`: how many rows have each result row's values, by `rowKey()`; it only goes down. */
  tuples: Map<string, number>
}

/** A read as its result needs it (`LiveRead`). */
type ReadOf = {
  shape: ReadShape
  params: readonly unknown[]
  operands: readonly OperandValue[] | undefined
}

/** What `read` returned, from its rows' hidden columns; `seedRow`: the seeds, when no row carries them. */
function resultOf(
  rows: HiddenValue[][],
  { read, seedRow }: { read: ReadOf; seedRow: (string | null)[] | undefined },
): Result {
  const { sort, aliases, hiddenColumns, distinct } = read.shape
  const operands = read.operands ?? []
  const keyed = new Map<number, Set<string | null | undefined>>()
  const values = (hidden: number) =>
    getOrCreate(keyed, hidden, () => keysOf(rows, hidden, hiddenColumns[hidden]?.column))
  const sortTexts = (row: HiddenValue[] | undefined) =>
    row && sort?.map((key) => readValue(key.value, sortedRow(key, row), operands))
  return {
    ...pageOf(read, rows.length),
    values,
    first: sortTexts(rows[0]),
    last: sortTexts(rows.at(-1)),
    seeds: seedsOf(aliases, rows[0] ?? seedRow),
    counts: existsCounts(aliases, rows),
    tuples: distinctCounts(distinct, rows),
  }
}

/** Whether the page of `returned` rows is full, whether its limit may have left rows out, and whether its offset
 *  may have skipped some. */
function pageOf({ shape, params }: ReadOf, returned: number): { full: boolean; cut: boolean; skipped: boolean } {
  const { limit, offset } = shape
  const count = limit && limitOf(boundText(limit, params))
  const known = count !== undefined && !Number.isNaN(count)
  const full = known && count >= 0 && returned >= count
  // `OFFSET NULL` skips none, and so does a negative one on SQLite.
  const offsetText = offset && boundText(offset, params)
  const skipped = offset !== undefined && offsetText !== null && !(Number(offsetText) <= 0)
  return { full, cut: full || (limit !== undefined && !known), skipped }
}

/** How many rows a `LIMIT` of `text` allows; `NaN` when that isn't known. */
function limitOf(text: string | null | undefined): number {
  // `LIMIT NULL` is no limit, and so is a negative one on SQLite.
  if (text === null) return -1
  return Number(text)
}

function boundText(bound: Bound, params: readonly unknown[]): string | null | undefined {
  if (bound.kind === 'param') return paramText(params[bound.index])
  if (bound.kind === 'const') return bound.text
  return undefined
}

/** The columns `key` reads of a row of the result, from its hidden columns. */
function sortedRow({ reads }: SortKey, hiddenRow: HiddenValue[]): Row {
  const row: Record<string, string | null> = {}
  for (const { column, hidden } of reads) {
    const text = hiddenRow[hidden]
    if (text !== undefined) row[column.name] = text
  }
  return row
}

/** Each join seed's keys, from the row carrying them. */
function seedsOf(aliases: Alias[], row: readonly HiddenValue[] | undefined): Result['seeds'] {
  const seeds: Result['seeds'] = new Map()
  for (const alias of aliases) {
    if (alias.role !== 'top') continue
    for (const { seed, partnerColumn } of alias.joins) {
      if (seed !== undefined) seeds.set(seed, seedKeys(row?.[seed], partnerColumn))
    }
  }
  return seeds
}

/** Per `EXISTS`, how many rows it found for each outer row of `rows`, by correlation key. */
function existsCounts(aliases: Alias[], rows: HiddenValue[][]): Result['counts'] {
  const counts: Result['counts'] = new Map()
  for (const alias of aliases) {
    if (alias.role !== 'exists') continue
    const { parentColumn, hidden } = alias.correlation
    const found = new Map<string | undefined, number>()
    for (const row of rows) {
      const parent = row[hidden]
      if (parent != null) found.set(valueKey(parent, parentColumn), Number(row[alias.countHidden]))
    }
    counts.set(alias.countHidden, found)
  }
  return counts
}

/** For a `SELECT DISTINCT`: how many rows have each result row's values (`countHidden`). */
function distinctCounts(distinct: ReadShape['distinct'], rows: HiddenValue[][]): Result['tuples'] {
  const tuples: Result['tuples'] = new Map()
  if (!distinct) return tuples
  const { columns, countHidden } = distinct
  for (const row of rows) {
    const key = tupleKey(
      columns.map((c) => c.column),
      columns.map((c) => row[c.hidden]),
    )
    if (key !== undefined) tuples.set(key, Number(row[countHidden]))
  }
  return tuples
}

/** A key for a row's values of `columns`; `undefined` when one is missing or can't be keyed. */
function rowKey(columns: { column: Column }[], row: Row): string | undefined {
  return tupleKey(
    columns.map((c) => c.column),
    columns.map((c) => row[c.column.name]),
  )
}

/** The keys of one hidden column's values in `rows`. */
function keysOf(rows: HiddenValue[][], hidden: number, column: Column | undefined): Set<string | null | undefined> {
  const keys = new Set<string | null | undefined>()
  for (const row of rows) keys.add(column && keyOf(row[hidden], column))
  return keys
}

/** A seed column's JSON array as keys; `undefined` when there was no row to carry it, or too many values. */
function seedKeys(text: string | null | undefined, column: Column): Set<string | undefined> | undefined {
  if (typeof text !== 'string') return undefined
  const values = JSON.parse(text) as (string | number | null)[]
  if (values.length > SEED_LIMIT) return undefined
  const keys = new Set<string | undefined>()
  for (const value of values) {
    // `NULL` joins nothing.
    if (value === null) continue
    // A number is a value of another class than the column's (`Dialect.text()`): no value known as text equals it.
    if (typeof value === 'number') keys.add(undefined)
    else keys.add(valueKey(value, column))
  }
  return keys
}

function wasInResult(result: Result, alias: TopAlias, row: Row): boolean {
  // A joined row was only in the result with a partner in it: an inner join's, or the outer row of a null-extended
  // side.
  for (const { column, hidden } of [...alias.partners, ...alias.joins]) {
    if (hidden !== undefined && !inResult(result, row[column.name], column, hidden)) return false
  }
  return alias.primaryKey.every(({ column, hidden }) => keyInResult(result, row[column.name], column, hidden))
}

function mayHavePartner(result: Result, join: Join, row: Row): boolean {
  const value = row[join.column.name]
  // `NULL` equals nothing.
  if (value === null) return false
  if (value === undefined || join.seed === undefined) return true
  const seed = result.seeds.get(join.seed)
  return !seed || seed.has(valueKey(value, join.partnerColumn))
}

/** A matching row of `alias` may be a partner of rows written later: its value joins the seeds. */
function growSeeds(seeds: Result['seeds'], alias: TopAlias, row: Row): void {
  for (const { column, seed } of alias.seeds) {
    const value = row[column.name]
    if (value === undefined) seeds.set(seed, undefined)
    else if (value !== null) seeds.get(seed)?.add(valueKey(value, column))
    // Past the limit, as for a result listing too many: unknown.
    if ((seeds.get(seed)?.size ?? 0) > SEED_LIMIT) seeds.set(seed, undefined)
  }
}

/** A primary key's `NULL`, which SQLite allows, was in the result when a row of it had one. */
function keyInResult(result: Result, text: string | null | undefined, column: Column, hidden: number): boolean {
  if (text !== null) return inResult(result, text, column, hidden)
  const values = result.values(hidden)
  return values.has(null) || values.has(undefined)
}

/** Whether a row of the result has the value; `true` when it can't be told (a `citext`). */
function inResult(result: Result, text: string | null | undefined, column: Column, hidden: number): boolean {
  if (text === undefined) return true
  // `NULL` joins nothing.
  if (text === null) return false
  const key = valueKey(text, column)
  const values = result.values(hidden)
  return key === undefined || values.has(undefined) || values.has(key)
}

function surelyInResult(result: Result, text: HiddenValue, column: Column, hidden: number): boolean {
  const key = keyOf(text, column)
  return key !== undefined && result.values(hidden).has(key)
}
