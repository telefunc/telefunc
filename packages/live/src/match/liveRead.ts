export { LiveRead }

import { getOrCreate } from 'telefunc/__internal'
import type { Column } from '../core/catalog.js'
import { compareValues, keyOf, paramText, tupleKey, valueKey, type HiddenValue } from '../core/types.js'
import { PRECISION_BUDGET, type Change, type Row, type Rows } from '../core/vocabulary.js'
import { assert } from '../util/assert.js'
import { isTrue, mayBeTrue } from './truth.js'
import { SEED_LIMIT } from './instrument.js'
import type { OperandValue } from './operands.js'
import { readValue } from './values.js'
import type {
  Alias,
  AntiAlias,
  Bound,
  ChildAlias,
  ExistsAlias,
  Join,
  ReadShape,
  SortKey,
  TopAlias,
} from './readShape.js'
import { tallyOf, type Tally } from './tally/tally.js'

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

/** A change's rows as an alias of the read sees them: `old` and `now` when they may match its condition, whether each
 *  surely does were it not for the other tables, the limit and the offset, whether `several` rows had the old one's
 *  values (a delete of several). */
type Matching = {
  old: Row | undefined
  now: Row | undefined
  oldSurely: boolean
  newSurely: boolean
  several: boolean
}

/** One `SELECT` a telefunction ran, while a client watches its result: decides which changes can alter it. */
class LiveRead {
  readonly shape: ReadShape
  readonly params: readonly unknown[]
  /** The values of the shape's operands as Postgres gave them; `undefined` until known. */
  operands: readonly OperandValue[] | undefined
  /** When its rows came (`performance.now()`). */
  rowsAt: number | undefined
  private result: Result | undefined
  private tally: Tally | undefined
  /** Changes that arrived while the statement ran: they are judged once its result is known. */
  private pending: Change[] | undefined = []
  private affected = false
  private readonly onAffected: () => void

  constructor(
    shape: ReadShape,
    params: readonly unknown[],
    operands: readonly OperandValue[] | undefined,
    onAffected: () => void,
  ) {
    this.shape = shape
    this.params = params
    this.operands = operands
    this.onAffected = onAffected
  }

  /** The statement's result: its rows' hidden columns as text, one array per row (another value is unknown:
   *  `Dialect.text()`); the rows of the shape's `state` query, when it ran; and its operands' values, when they weren't
   *  known. */
  resolve(hiddenRows: unknown[][] | undefined, state?: Rows, operands?: readonly OperandValue[]): void {
    this.rowsAt ??= performance.now()
    this.operands ??= operands
    const { tally } = this.shape
    const rows = hiddenRows?.map((row) => row.map(textOf))
    if (rows && tally) this.tally = state && tallyOf(tally, this.operands ?? [], rows, state)
    else if (rows) this.result = this.resultOf(rows, state?.[0])
    const { pending } = this
    assert(pending)
    this.pending = undefined
    for (const change of pending) this.consider(change)
  }

  /** Whether a change, or its transaction's rollback, may have altered its result: once it may, it stays so. */
  get isAffected(): boolean {
    return this.affected
  }

  consider(change: Change): void {
    if (this.affected) return
    if (!this.pending) {
      if (this.affects(change)) this.affect()
      return
    }
    this.pending.push(change)
    // Past the budget, the changes waiting aren't kept: any of them may alter the result.
    if (this.pending.length > PRECISION_BUDGET) {
      this.pending = []
      this.affect()
    }
  }

  /** The transaction it ran in undid what it may have returned (`ConnectionSession.readMade()`). */
  undone(): void {
    if (!this.affected) this.affect()
  }

  private affect(): void {
    this.affected = true
    this.onAffected()
  }

  /** Whether `change` can alter this read's result; `true` whenever that can't be ruled out. */
  affects(change: Change): boolean {
    const { alsoReads, aliases } = this.shape
    if (change.since !== undefined && this.rowsAt !== undefined && this.rowsAt < change.since) return false
    if (change.table === '*' || alsoReads === 'all' || alsoReads.has(change.table)) return true
    const through = aliases.filter((alias) => alias.table.id === change.table)
    if (change.kind === 'unknown' || change.kind === 'schema') return through.length > 0
    return through.some((alias) => this.affectsThrough(alias, change))
  }

  private affectsThrough(alias: Alias, change: Change & { kind: 'insert' | 'update' | 'delete' }): boolean {
    const matching = this.matchingOf(alias, change)
    if (!matching) return false
    const { old, now, oldSurely, newSurely, several } = matching
    if (this.tally) return this.tally.changed(alias, { old, now, surely: oldSurely && newSurely, several })
    const result = this.result
    if (!result) return true
    if (alias.role === 'other') return true
    if (alias.role === 'child') return this.childChanged(result, alias, matching)
    if (alias.role === 'exists') return this.existsChanged(result, alias, matching)
    if (alias.role === 'anti') return this.antiChanged(result, alias, matching)
    return this.topChanged(result, alias, matching)
  }

  /** `change`'s rows as `alias` sees them; `undefined` when neither may match, or nothing the read uses changed. */
  private matchingOf(alias: Alias, change: Change & { kind: 'insert' | 'update' | 'delete' }): Matching | undefined {
    const old = change.kind === 'insert' ? undefined : change.old
    const now = change.kind === 'delete' ? undefined : change.new
    const operands = this.operands ?? []
    const oldTruth = old && alias.condition(old, operands)
    const newTruth = now && alias.condition(now, operands)
    const oldMatches = oldTruth !== undefined && mayBeTrue(oldTruth)
    const newMatches = newTruth !== undefined && mayBeTrue(newTruth)
    if (!oldMatches && !newMatches) return undefined
    if (change.kind === 'update' && unchanged(alias, change)) {
      this.followKey(alias, change)
      return undefined
    }
    return {
      old: oldMatches ? old : undefined,
      now: newMatches ? now : undefined,
      oldSurely: oldTruth !== undefined && isTrue(oldTruth),
      newSurely: newTruth !== undefined && isTrue(newTruth),
      several: change.kind === 'delete' && change.several === true,
    }
  }

  /** A row of the result stays in it under a new primary key, which the statement doesn't use. */
  private followKey(alias: Alias, { old, new: now }: Change & { kind: 'update' }): void {
    const { result } = this
    if (alias.role !== 'top' || !result || !wasInResult(result, alias, old)) return
    for (const { column, hidden } of alias.primaryKey) result.values(hidden).add(keyOf(now[column.name], column))
  }

  /** A row of a table in the outer `FROM`: it changes the result when it was in it, may enter it, or leaves from before
   *  the page. */
  private topChanged(result: Result, alias: TopAlias, matching: Matching): boolean {
    const { old, now } = matching
    if (now) growSeeds(result.seeds, alias, now)
    const { distinct } = this.shape
    if (distinct) return this.distinctChanged(result, alias, distinct.columns, matching)
    if (this.staysOutside(result, alias, matching)) return false
    if (old && wasInResult(result, alias, old)) return true
    if (now && this.mayEnter(result, alias, now)) return true
    // A row leaving from before the page moves the page.
    return old !== undefined && result.skipped && this.maySortBefore(alias, old, result.first)
  }

  /** A row of a subquery filling columns of the outer rows: it changes them when it was or is tied to one. */
  private childChanged(result: Result, alias: ChildAlias, { old, now }: Matching): boolean {
    return alias.correlations.some(
      ({ column, hidden }) =>
        (old !== undefined && inResult(result, old[column.name], column, hidden)) ||
        (now !== undefined && inResult(result, now[column.name], column, hidden)),
    )
  }

  /** A row of a one-table read that surely matches before and after, sorting the same, and wasn't in the result: it
   *  neither enters nor moves the page. */
  private staysOutside(result: Result, alias: TopAlias, { old, now, oldSurely, newSurely }: Matching): boolean {
    if (!old || !now || !(oldSurely && newSurely)) return false
    const { aliases, sort } = this.shape
    if (aliases.length !== 1 || !sort || wasInResult(result, alias, old)) return false
    return sort.every((key) => {
      const [before, after] = [this.sortText(key, old), this.sortText(key, now)]
      return before !== undefined && before === after
    })
  }

  private mayEnter(result: Result, alias: TopAlias, row: Row): boolean {
    if (alias.nullable) {
      // A row of the null-extended side only joins outer rows, which only the limit and the offset may leave out of the
      // result: a side tested past its join's `ON` isn't `top` (`unpairFilteredSides()`).
      if (alias.partners.length === 0 || result.cut || result.skipped) return true
      return alias.partners.every(({ column, hidden }) => inResult(result, row[column.name], column, hidden))
    }
    if (!alias.joins.every((join) => mayHavePartner(result, join, row))) return false
    if (!result.full) return true
    return this.maySortBefore(alias, row, result.last)
  }

  /** A row of a `SELECT DISTINCT` of `columns`: its values enter when no row had them, leave when it was their last
   *  row. */
  private distinctChanged(
    result: Result,
    alias: TopAlias,
    columns: { column: Column }[],
    { old, now, newSurely, several }: Matching,
  ): boolean {
    const { tuples, first, skipped } = result
    const before = old && rowKey(columns, old)
    const after = now && rowKey(columns, now)
    if (now && (after === undefined || !tuples.has(after)) && this.mayEnter(result, alias, now)) return true
    if (!old) return false
    if (before === undefined) return true
    if (newSurely && before === after) return false
    // Values before the page, whose last row may have left.
    const count = tuples.get(before)
    if (count === undefined) return skipped && this.maySortBefore(alias, old, first)
    if (several) return true
    const left = count - 1
    tuples.set(before, left)
    return left <= 0
  }

  /** A row of an `EXISTS` subquery: its outer row may enter when it is the first found, leave when it was the last. */
  private existsChanged(result: Result, alias: ExistsAlias, { old, now, newSurely, several }: Matching): boolean {
    const { column, hidden } = alias.correlation
    const before = old?.[column.name]
    const after = now?.[column.name]
    if (old && before === undefined) return true
    if (now && after !== null && !surelyInResult(result, after, column, hidden)) return true
    if (before === undefined || before === null || (newSurely && before === after)) return false
    // An outer row before the page that loses its last row moves the page.
    if (!inResult(result, before, column, hidden)) return result.skipped
    if (several) return true
    const counts = result.counts.get(alias.countHidden)
    assert(counts)
    const key = valueKey(before, column)
    const left = (counts.get(key) ?? 1) - 1
    counts.set(key, left)
    return key === undefined || left <= 0
  }

  /** A row of a `NOT EXISTS` subquery: its outer row leaves when it is found for it, and may enter when it was the last
   *  found for it. */
  private antiChanged(result: Result, alias: AntiAlias, { old, now, newSurely }: Matching): boolean {
    const { column, hidden } = alias.correlation
    const before = old?.[column.name]
    const after = now?.[column.name]
    // An outer row the page doesn't hold was already out, or past the page; with an `OFFSET`, maybe before it.
    if (now && after !== null && (result.skipped || inResult(result, after, column, hidden))) return true
    return old !== undefined && before !== null && !(newSurely && before === after)
  }

  /** Whether `row` may sort before the boundary row, as one that ties with it or whose order is unknown may: past the
   *  first keys, its own, the order of the rows it joins is unknown. */
  private maySortBefore(alias: Alias, row: Row, boundary: HiddenValue[] | undefined): boolean {
    const keys = this.shape.sort
    if (!keys || !boundary) return true
    for (const [i, key] of keys.entries()) {
      if (key.alias !== alias) return true
      const order = orderOf(key, this.sortText(key, row), boundary[i])
      if (order === undefined) return true
      if (order !== 0) return order < 0
    }
    return true
  }

  /** The value `key` sorts `row` by. */
  private sortText(key: SortKey, row: Row): HiddenValue {
    return readValue(key.value, row, this.operands ?? [])
  }

  /** `seedRow`: the seeds, when no row carries them. */
  private resultOf(rows: HiddenValue[][], seedRow: (string | null)[] | undefined): Result {
    const { sort, aliases, hiddenColumns, distinct } = this.shape
    const keyed = new Map<number, Set<string | null | undefined>>()
    const values = (hidden: number) =>
      getOrCreate(keyed, hidden, () => keysOf(rows, hidden, hiddenColumns[hidden]?.column))
    const sortTexts = (row: HiddenValue[] | undefined) =>
      row && sort?.map((key) => this.sortText(key, sortedRow(key, row)))
    return {
      ...this.pageOf(rows.length),
      values,
      first: sortTexts(rows[0]),
      last: sortTexts(rows.at(-1)),
      seeds: seedsOf(aliases, rows[0] ?? seedRow),
      counts: existsCounts(aliases, rows),
      tuples: distinct ? distinctCounts(distinct.columns, distinct.countHidden, rows) : new Map(),
    }
  }

  /** Whether the page of `returned` rows is full, whether its limit may have left rows out, and whether its offset
   *  may have skipped some. */
  private pageOf(returned: number): { full: boolean; cut: boolean; skipped: boolean } {
    const { limit, offset } = this.shape
    const limitText = limit && this.boundText(limit)
    // `LIMIT NULL` is no limit, and so is a negative one on SQLite.
    const count = limitText === null ? -1 : Number(limitText)
    const known = limit !== undefined && !Number.isNaN(count)
    const full = known && count >= 0 && returned >= count
    // `OFFSET NULL` skips none, and so does a negative one on SQLite.
    const offsetText = offset && this.boundText(offset)
    const skipped = offset !== undefined && offsetText !== null && !(Number(offsetText) <= 0)
    return { full, cut: full || (limit !== undefined && !known), skipped }
  }

  private boundText(bound: Bound): string | null | undefined {
    if (bound.kind === 'param') return paramText(this.params[bound.index])
    return bound.kind === 'const' ? bound.text : undefined
  }
}

/** How a row's value `a` sorts against `b` by `key`: below 0 before it, above 0 after it; `undefined` when unknown. */
function orderOf(key: SortKey, a: HiddenValue, b: HiddenValue): number | undefined {
  if (a === undefined || b === undefined) return undefined
  if (a === null && b === null) return 0
  if (a === null || b === null) return (a === null) === key.nullsFirst ? -1 : 1
  const compared = compareValues(a, b, key.type)
  if (compared === undefined) return undefined
  return key.descending ? -compared : compared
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

/** For a `SELECT DISTINCT` of `columns`: how many rows have each result row's values (`countHidden`). */
function distinctCounts(
  columns: { column: Column; hidden: number }[],
  countHidden: number,
  rows: HiddenValue[][],
): Map<string, number> {
  const tuples = new Map<string, number>()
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

function textOf(value: unknown): HiddenValue {
  return typeof value === 'string' || value === null ? value : undefined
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
    keys.add(typeof value === 'number' ? undefined : valueKey(value, column))
  }
  return keys
}

/** Nothing the statement uses changed. */
function unchanged(alias: Alias, { old, new: now, kept }: Change & { kind: 'update' }): boolean {
  for (const name of alias.referenced) {
    if (kept?.includes(name)) continue
    const before = old[name]
    if (before === undefined || before !== now[name]) return false
  }
  return true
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
