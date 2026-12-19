export { LiveRead }

import type { Column } from '../core/catalog.js'
import { compareValues, paramText, tupleKey, valueKey, type HiddenValue } from '../core/types.js'
import type { Change, Row } from '../core/vocabulary.js'
import { isTrue, mayBeTrue } from './condition.js'
import { SEED_LIMIT } from './instrument.js'
import type { OperandValue } from './operands.js'
import type { Alias, AntiAlias, ChildAlias, ExistsAlias, Join, ReadShape, TopAlias } from './readShape.js'
import { Tally } from './tally.js'

/** What the read returned, as far as the matcher needs it. */
type Result = {
  /** The page is full: a row sorting after its last row can't enter. */
  full: boolean
  /** The limit may have left rows out: the page is full, or its limit's value isn't known. */
  cut: boolean
  /** A hidden column's canonical keys of its values; `undefined` entries can't be keyed. Keyed when a change first
   *  asks: most results are replaced by a refetch before any change does. */
  values(hidden: number): Set<string | undefined>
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

/** One `SELECT` a telefunction ran, while a client watches its result: decides which changes can alter it. */
class LiveRead {
  readonly shape: ReadShape
  readonly params: readonly unknown[]
  /** The values of the shape's operands as Postgres gave them; `undefined` until known. */
  operands: readonly OperandValue[] | undefined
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
  resolve(hiddenRows: unknown[][] | undefined, state?: (string | null)[][], operands?: readonly OperandValue[]): void {
    this.operands ??= operands
    const { tally } = this.shape
    const rows = hiddenRows?.map((row) => row.map(textOf))
    if (rows && tally) this.tally = state && Tally.of(tally, this.operands ?? [], rows, state)
    else if (rows) this.result = this.resultOf(rows, state?.[0])
    const pending = this.pending!
    this.pending = undefined
    for (const change of pending) this.consider(change)
  }

  /** Whether a change, or its transaction's rollback, may have altered its result: once it may, it stays so. */
  get isAffected(): boolean {
    return this.affected
  }

  consider(change: Change): void {
    if (this.affected) return
    if (this.pending) {
      this.pending.push(change)
      return
    }
    if (!this.affects(change)) return
    this.affected = true
    this.onAffected()
  }

  /** The transaction it ran in undid what it may have returned (`ConnectionSession.readMade()`). */
  undone(): void {
    if (this.affected) return
    this.affected = true
    this.onAffected()
  }

  /** Whether `change` can alter this read's result; `true` whenever that can't be ruled out. */
  affects(change: Change): boolean {
    const { alsoReads, aliases } = this.shape
    if (change.table === '*' || alsoReads === 'all' || alsoReads.has(change.table)) return true
    const through = aliases.filter((alias) => alias.table.id === change.table)
    if (change.kind === 'unknown' || change.kind === 'schema') return through.length > 0
    return through.some((alias) => this.affectsThrough(alias, change))
  }

  private affectsThrough(alias: Alias, change: Change & { kind: 'insert' | 'update' | 'delete' }): boolean {
    const old = change.kind === 'insert' ? undefined : change.old
    const now = change.kind === 'delete' ? undefined : change.new
    const operands = this.operands ?? []
    const oldTruth = old && alias.condition(old, operands)
    const newTruth = now && alias.condition(now, operands)
    const oldMatches = oldTruth !== undefined && mayBeTrue(oldTruth)
    const newMatches = newTruth !== undefined && mayBeTrue(newTruth)
    // Surely part of the result, were it not for the other tables, the limit and the offset.
    const oldSurely = oldTruth !== undefined && isTrue(oldTruth)
    const newSurely = newTruth !== undefined && isTrue(newTruth)
    if (!oldMatches && !newMatches) return false
    if (old && now && unchanged(alias, old, now)) return false
    const several = change.kind === 'delete' && change.several === true
    const [before, after] = [oldMatches ? old : undefined, newMatches ? now : undefined]
    if (this.tally) return this.tally.changed(alias, before, after, oldSurely && newSurely, several)
    const result = this.result
    if (!result) return true
    switch (alias.role) {
      case 'other':
        return true
      case 'child':
        return this.childChanged(result, alias, before, after)
      case 'exists':
        return this.existsChanged(result, alias, before, after, newSurely, several)
      case 'anti':
        return this.antiChanged(result, alias, before, after, newSurely)
    }
    if (after) growSeeds(result, alias, after)
    const { distinct } = this.shape
    if (distinct) return this.distinctChanged(result, distinct.columns, alias, before, after, newSurely, several)
    if (old && now && oldSurely && newSurely && this.staysOutside(result, alias, old, now)) return false
    if (before && wasInResult(result, alias, before)) return true
    if (after && this.mayEnter(result, alias, after, change.kind === 'insert')) return true
    // A row leaving from before the page moves the page.
    if (before && this.shape.offset && this.sortsBefore(alias, before, result.first)) return true
    return false
  }

  /** A row of a subquery filling columns of the outer rows: it changes them when it was or is tied to one. */
  private childChanged(result: Result, alias: ChildAlias, old: Row | undefined, now: Row | undefined): boolean {
    return alias.correlations.some(
      ({ column, hidden }) =>
        (old !== undefined && inResult(result, old[column.name], column, hidden)) ||
        (now !== undefined && inResult(result, now[column.name], column, hidden)),
    )
  }

  /** A row of a one-table read that surely matches before and after, sorting the same, and wasn't in the result: it
   *  neither enters nor moves the page. */
  private staysOutside(result: Result, alias: TopAlias, old: Row, now: Row): boolean {
    const { aliases, sort } = this.shape
    if (aliases.length !== 1 || !sort || wasInResult(result, alias, old)) return false
    return sort.every((key) => old[key.column.name] !== undefined && old[key.column.name] === now[key.column.name])
  }

  private mayEnter(result: Result, alias: TopAlias, row: Row, inserted: boolean): boolean {
    if (alias.nullable) {
      // A row of the null-extended side only joins outer rows; every outer row is in a result the limit didn't cut.
      if (alias.partners.length === 0 || result.cut) return true
      return alias.partners.every(({ column, hidden }) => inResult(result, row[column.name], column, hidden))
    }
    if (!alias.joins.every((join) => mayHavePartner(result, join, row, inserted))) return false
    if (!result.full) return true
    return this.sortsBefore(alias, row, result.last, true)
  }

  /** A row of a `SELECT DISTINCT` (`old` and `now` when they may match it; `several` rows matching `old`): its values
   *  enter when no row had them, leave when it was their last row. */
  private distinctChanged(
    result: Result,
    columns: { column: Column }[],
    alias: TopAlias,
    old: Row | undefined,
    now: Row | undefined,
    newSurely: boolean,
    several: boolean,
  ): boolean {
    const { tuples, first } = result
    const before = old && rowKey(columns, old)
    const after = now && rowKey(columns, now)
    if (now && (after === undefined || !tuples.has(after)) && this.mayEnter(result, alias, now, false)) return true
    if (!old) return false
    if (before === undefined) return true
    if (newSurely && before === after) return false
    // Values before the page, whose last row may have left.
    if (!tuples.has(before)) return this.shape.offset !== undefined && this.sortsBefore(alias, old, first)
    if (several) return true
    const left = tuples.get(before)! - 1
    tuples.set(before, left)
    return left <= 0
  }

  /** A row of an `EXISTS` subquery (`old` and `now` when they may match it; `several` rows matching `old`): its outer
   *  row may enter when it is the first found, leave when it was the last. */
  private existsChanged(
    result: Result,
    alias: ExistsAlias,
    old: Row | undefined,
    now: Row | undefined,
    newSurely: boolean,
    several: boolean,
  ): boolean {
    const { column, hidden } = alias.correlation
    const before = old?.[column.name]
    const after = now?.[column.name]
    if (old && before === undefined) return true
    if (now && after !== null && !inResult(result, after, column, hidden)) return true
    if (before === undefined || before === null || (newSurely && before === after)) return false
    // An outer row before the page that loses its last row moves the page.
    if (!inResult(result, before, column, hidden)) return this.shape.offset !== undefined
    if (several) return true
    const counts = result.counts.get(alias.countHidden)!
    const key = valueKey(before, column)
    const left = (counts.get(key) ?? 1) - 1
    counts.set(key, left)
    return key === undefined || left <= 0
  }

  /** A row of a `NOT EXISTS` subquery (`old` and `now` when they may match it): its outer row leaves when it is found
   *  for it, and may enter when it was the last found for it. */
  private antiChanged(
    result: Result,
    alias: AntiAlias,
    old: Row | undefined,
    now: Row | undefined,
    newSurely: boolean,
  ): boolean {
    const { column, hidden } = alias.correlation
    const before = old?.[column.name]
    const after = now?.[column.name]
    // An outer row the page doesn't hold was already out, or past the page; with an `OFFSET`, maybe before it.
    const offset = this.shape.offset !== undefined
    if (now && after !== null && (offset || inResult(result, after, column, hidden))) return true
    return old !== undefined && before !== null && !(newSurely && before === after)
  }

  /** Whether `row` sorts before the boundary row (or ties with it, when `orEqual`). Unknown order counts as before. */
  private sortsBefore(alias: Alias, row: Row, boundary: HiddenValue[] | undefined, orEqual = false): boolean {
    const keys = this.shape.sort
    if (!keys || !boundary || keys.some((k) => k.alias !== alias)) return true
    for (let i = 0; i < keys.length; i++) {
      const key = keys[i]!
      const a = row[key.column.name]
      const b = boundary[i]
      if (a === undefined || b === undefined) return true
      let order: number
      if (a === null || b === null) order = a === b ? 0 : (a === null) === key.nullsFirst ? -1 : 1
      else {
        const compared = compareValues(a, b, key.column)
        if (compared === undefined) return true
        order = key.descending ? -compared : compared
      }
      if (order !== 0) return order < 0
    }
    return orEqual
  }

  /** `seedRow`: the seeds, when no row carries them. */
  private resultOf(rows: HiddenValue[][], seedRow: (string | null)[] | undefined): Result {
    const { sort, limit } = this.shape
    const keyed = new Map<number, Set<string | undefined>>()
    const values = (hidden: number) => {
      let keys = keyed.get(hidden)
      if (!keys) keyed.set(hidden, (keys = keysOf(rows, hidden, this.shape.hiddenColumns[hidden]?.column)))
      return keys
    }
    const limitText =
      limit?.kind === 'param' ? paramText(this.params[limit.index]) : limit?.kind === 'const' ? limit.text : undefined
    // `LIMIT NULL` is no limit, and so is a negative one on SQLite.
    const count = limitText === null ? -1 : Number(limitText)
    const known = limit !== undefined && !Number.isNaN(count)
    const full = known && count >= 0 && rows.length >= count
    const cut = full || (limit !== undefined && !known)
    const sortTexts = (row: HiddenValue[] | undefined) => (row && sort ? sort.map((k) => row[k.hidden]!) : undefined)
    const seeds: Result['seeds'] = new Map()
    const counts: Result['counts'] = new Map()
    for (const alias of this.shape.aliases) {
      if (alias.role === 'top') {
        for (const { seed, partnerColumn } of alias.joins) {
          if (seed !== undefined) seeds.set(seed, seedKeys((rows[0] ?? seedRow)?.[seed], partnerColumn))
        }
      }
      if (alias.role !== 'exists') continue
      const { parentColumn, hidden } = alias.correlation
      const found = new Map<string | undefined, number>()
      for (const row of rows) {
        const parent = row[hidden]
        if (parent != null) found.set(valueKey(parent, parentColumn), Number(row[alias.countHidden]))
      }
      counts.set(alias.countHidden, found)
    }
    const tuples = new Map<string, number>()
    const { distinct } = this.shape
    if (distinct) {
      for (const row of rows) {
        const key = rowKey(
          distinct.columns,
          Object.fromEntries(distinct.columns.map((c) => [c.column.name, row[c.hidden]!])),
        )
        if (key !== undefined) tuples.set(key, Number(row[distinct.countHidden]))
      }
    }
    return { full, cut, values, first: sortTexts(rows[0]), last: sortTexts(rows.at(-1)), seeds, counts, tuples }
  }
}

/** A key for a row's values of `columns`; `undefined` when one is missing or can't be keyed. */
function rowKey(columns: { column: Column }[], row: Row): string | undefined {
  return tupleKey(
    columns.map((c) => c.column),
    columns.map((c) => row[c.column.name]),
  )
}

/** The keys of one hidden column's values in `rows`. */
function keysOf(rows: HiddenValue[][], hidden: number, column: Column | undefined): Set<string | undefined> {
  const keys = new Set<string | undefined>()
  for (const row of rows) {
    const text = row[hidden]
    if (text !== null && text !== undefined) keys.add(column ? valueKey(text, column) : undefined)
  }
  return keys
}

function textOf(value: unknown): HiddenValue {
  return typeof value === 'string' || value === null ? value : undefined
}

/** A seed column's JSON array as keys; `undefined` when there was no row to carry it, or too many values. */
function seedKeys(text: string | null | undefined, column: Column): Set<string | undefined> | undefined {
  if (typeof text !== 'string') return undefined
  const values = JSON.parse(text) as (string | number)[]
  if (values.length > SEED_LIMIT) return undefined
  // A number is a value of another class than the column's (`Dialect.text()`): no value known as text equals it.
  return new Set(values.map((v) => (typeof v === 'number' ? undefined : valueKey(v, column))))
}

/** Nothing the statement uses changed. */
function unchanged(alias: Alias, old: Row, now: Row): boolean {
  const columns = alias.referenced === 'all' ? alias.table.columns.map((c) => c.name) : alias.referenced
  for (const name of columns) {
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
  return alias.primaryKey.every(({ column, hidden }) => inResult(result, row[column.name], column, hidden))
}

function mayHavePartner(result: Result, join: Join, row: Row, inserted: boolean): boolean {
  const value = row[join.column.name]
  // `NULL` equals nothing; nothing referenced a row before it existed.
  if (value === null || (inserted && join.referenced)) return false
  if (value === undefined || join.seed === undefined) return true
  const seed = result.seeds.get(join.seed)
  return !seed || seed.has(valueKey(value, join.partnerColumn))
}

/** A matching row of `alias` may be a partner of rows written later: its value joins the seeds. */
function growSeeds(result: Result, alias: TopAlias, row: Row): void {
  const { seeds } = result
  for (const { column, seed } of alias.seeds) {
    const value = row[column.name]
    if (value === undefined) seeds.set(seed, undefined)
    else if (value !== null) seeds.get(seed)?.add(valueKey(value, column))
  }
}

function inResult(result: Result, text: string | null | undefined, column: Column, hidden: number): boolean {
  if (text === undefined) return true
  // `NULL` joins nothing.
  if (text === null) return false
  const key = valueKey(text, column)
  const values = result.values(hidden)
  return key === undefined || values.has(undefined) || values.has(key)
}
