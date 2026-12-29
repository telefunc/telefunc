export { keptOf }
export type { Kept }

import { getOrCreate } from 'telefunc/__internal'
import type { Column } from '../../core/catalog.js'
import { compareValues, extremeType, keyOf, type HiddenValue } from '../../core/types.js'
import type { OperandValue } from '../operands.js'
import { NULL, UNKNOWN, type Truth } from '../truth.js'
import type { Growth } from './growth.js'
import { comparedBetween, countCompared, type Holds, type Range } from './range.js'
import type { Measure } from './shape.js'

/** What is kept of a group's rows for one measure. Each change to a row moves it, whatever the number of rows. */
abstract class Kept {
  /** The counts query found `rows` rows having `text`. */
  abstract seed(text: string | null, rows: number): void
  abstract enter(text: string | null): void
  abstract leave(text: string | null): void
  /** Every row having `text` may be gone; every row when it's unknown. */
  abstract mayLeave(text: HiddenValue): void
  /** Whether a row surely has a value: then its group has one. */
  abstract hasRow(): boolean

  /** Whether the read surely shows the same as it `shown`. */
  equals(_shown: string | null): boolean {
    return false
  }

  /** Whether it compares with the operand `text` as `holds` asks. */
  compared(_text: string, _holds: Holds): Truth {
    return UNKNOWN
  }
}

function keptOf(measure: Measure, operands: readonly OperandValue[], growth: Growth): Kept {
  const { column } = measure
  switch (measure.kind) {
    case 'min':
      return new Extreme(column, -1)
    case 'max':
      return new Extreme(column, 1)
    case 'distinct':
      return new Distinct(column, growth)
    case 'sum':
      return new Sum(column, growth)
    case 'comparedMin':
      return new ComparedExtreme(column, growth, -1, operands[measure.operand])
    case 'comparedMax':
      return new ComparedExtreme(column, growth, 1, operands[measure.operand])
  }
}

/** The least (`sign`: -1) or the greatest (1) value of a column, and how many rows have it. */
class Extreme extends Kept {
  /** `null` without a value; `undefined` once it may be another one. */
  private value: string | null | undefined = null
  /** How many rows surely have it. */
  private rows = 0
  /** Rows have it as different texts (`1.0` and `1.00`): which one is shown isn't told. */
  private isVaried = false
  private readonly column: Column
  private readonly sign: -1 | 1

  constructor(column: Column, sign: -1 | 1) {
    super()
    this.column = column
    this.sign = sign
  }

  seed(text: string | null, rows: number): void {
    const order = this.orderOf(text)
    if (order === 1) {
      this.value = text
      this.rows = rows
      this.isVaried = false
    } else if (order === 0) {
      this.rows += rows
      this.isVaried ||= text !== this.value
    } else if (order === undefined) this.value = undefined
  }

  enter(text: string | null): void {
    const order = this.orderOf(text)
    if (order === 0) this.isVaried ||= text !== this.value
    else if (order !== -1) this.value = undefined
  }

  leave(text: string | null): void {
    if (this.orderOf(text) === 0 && --this.rows <= 0) this.value = undefined
  }

  mayLeave(text: HiddenValue): void {
    const isAny = text === undefined && this.value !== null
    if (isAny || (text !== undefined && this.orderOf(text) === 0)) this.value = undefined
  }

  hasRow(): boolean {
    return typeof this.value === 'string'
  }

  override equals(shown: string | null): boolean {
    if (shown === null) return this.value === null
    return this.orderOf(shown) === 0 && !this.isVaried
  }

  override compared(text: string, holds: Holds): Truth {
    const { value, column } = this
    if (value === null) return NULL
    if (value === undefined || this.isVaried) return UNKNOWN
    const order = compareValues(value, text, extremeType(column))
    if (order === undefined) return UNKNOWN
    return holds(order)
  }

  /** 0: `text` is the value; 1: it takes its place; -1: it doesn't, as `NULL`; `undefined`: unknown. */
  private orderOf(text: string | null): -1 | 0 | 1 | undefined {
    const { value, column, sign } = this
    if (text === null) return -1
    if (value === null) return 1
    if (value === undefined) return undefined
    if (keyOf(text, column) === keyOf(value, column)) return 0
    if (sign === 1) return compareValues(text, value, column)
    return compareValues(value, text, column)
  }
}

/** Counts the rows of each value but `NULL`, and tells of each move of a count. */
abstract class ByValue extends Kept {
  protected readonly column: Column
  /** By key: equal values of different texts are one. */
  private readonly counts = new Map<HiddenValue, Range & { text: string }>()
  /** How many rows surely have one. */
  private least = 0
  private readonly growth: Growth

  constructor(column: Column, growth: Growth) {
    super()
    this.column = column
    this.growth = growth
  }

  /** The count of `text`'s value is `now`, moved by `by`. */
  protected abstract moved(text: string, by: Range, now: Range): void

  seed(text: string | null, rows: number): void {
    this.move(text, { lo: rows, hi: rows })
  }

  enter(text: string | null): void {
    this.move(text, { lo: 0, hi: 1 })
  }

  leave(text: string | null): void {
    this.move(text, { lo: -1, hi: 0 })
  }

  mayLeave(text: HiddenValue): void {
    const only = keyOf(text, this.column)
    for (const [key, { text, lo }] of this.counts)
      if (only === undefined || key === only) this.move(text, { lo: -lo, hi: 0 })
  }

  hasRow(): boolean {
    return this.least > 0
  }

  private move(text: string | null, by: Range): void {
    if (text === null) return
    const count = getOrCreate(this.counts, keyOf(text, this.column), () => {
      this.growth.add()
      return { text, lo: 0, hi: 0 }
    })
    // The row leaving may be one that wasn't surely there.
    const lo = Math.max(by.lo, -count.lo)
    count.lo += lo
    count.hi += by.hi
    this.least += lo
    this.moved(text, { lo, hi: by.hi }, count)
  }
}

/** `count(DISTINCT column)`. */
class Distinct extends ByValue {
  private readonly values: Range = { lo: 0, hi: 0 }

  protected moved(_text: string, by: Range, now: Range): void {
    this.values.lo += Number(now.lo > 0) - Number(now.lo - by.lo > 0)
    this.values.hi += Number(now.hi > 0) - Number(now.hi - by.hi > 0)
  }

  override equals(shown: string | null): boolean {
    const { lo, hi } = this.values
    return lo === hi && String(lo) === shown
  }

  override compared(text: string, holds: Holds): Truth {
    return countCompared(this.values, text, holds)
  }
}

const INTEGER = /^-?\d+$/
/** A whole number's text: an integer's, or a REAL's as SQLite prints a bound number (`9.0`), equal to that integer. */
const WHOLE = /^(-?\d+)(?:\.0+)?$/
const ZERO = BigInt(0)

/** `sum(column)` of integers. */
class Sum extends ByValue {
  /** The least and the most it may be. */
  private readonly sum = { lo: ZERO, hi: ZERO }
  /** The rows with a value: without one, the sum is `NULL`. */
  private readonly rows: Range = { lo: 0, hi: 0 }
  /** A value isn't an integer (SQLite keeps any in an `integer` column). */
  private isUnknown = false

  protected moved(text: string, by: Range): void {
    if (!INTEGER.test(text)) {
      this.isUnknown = true
      return
    }
    this.rows.lo += by.lo
    this.rows.hi += by.hi
    const value = BigInt(text)
    const [fewest, most] = [value * BigInt(by.lo), value * BigInt(by.hi)]
    // A value below 0 adds the least when the most rows have it.
    if (value < ZERO) this.add(most, fewest)
    else this.add(fewest, most)
  }

  private add(least: bigint, greatest: bigint): void {
    this.sum.lo += least
    this.sum.hi += greatest
  }

  override compared(text: string, holds: Holds): Truth {
    const digits = WHOLE.exec(text)?.[1]
    if (this.isUnknown || digits === undefined) return UNKNOWN
    if (this.rows.hi === 0) return NULL
    const compared = comparedBetween(this.sum, BigInt(digits), true, holds)
    if (this.rows.lo === 0) return compared | NULL
    return compared
  }
}

/** `min(column)` (`sign`: -1) or `max(column)` (1) compared with an operand: counts the rows by how each does. */
class ComparedExtreme extends ByValue {
  private readonly sign: -1 | 1
  private readonly operand: OperandValue
  /** The rows whose value is beyond the operand, those that have it, and those short of it. */
  private readonly rows = { beyond: { lo: 0, hi: 0 }, same: { lo: 0, hi: 0 }, short: { lo: 0, hi: 0 } }
  private isUnknown = false

  constructor(column: Column, growth: Growth, sign: -1 | 1, operand: OperandValue) {
    super(column, growth)
    this.sign = sign
    this.operand = operand
  }

  protected moved(text: string, by: Range): void {
    const order = this.orderOf(text)
    if (order === undefined) this.isUnknown = true
    else {
      const rows = this.rowsAt(order)
      rows.lo += by.lo
      rows.hi += by.hi
    }
  }

  /** How `text` compares with the operand. */
  private orderOf(text: string): -1 | 0 | 1 | undefined {
    if (typeof this.operand !== 'string') return undefined
    return compareValues(text, this.operand, this.column)
  }

  private rowsAt(order: -1 | 0 | 1): Range {
    if (order === 0) return this.rows.same
    if (order === this.sign) return this.rows.beyond
    return this.rows.short
  }

  override compared(_text: string, holds: Holds): Truth {
    if (this.isUnknown) return UNKNOWN
    const { beyond, same, short } = this.rows
    const furthestFirst = [
      { rows: beyond, truth: holds(this.sign) },
      { rows: same, truth: holds(0) },
      { rows: short, truth: holds(opposite(this.sign)) },
    ]
    let possible: Truth = 0
    for (const { rows, truth } of furthestFirst) {
      if (rows.hi > 0) possible |= truth
      // The furthest row decides.
      if (rows.lo > 0) return possible
    }
    return possible | NULL
  }
}

function opposite(sign: -1 | 1): -1 | 1 {
  if (sign === 1) return -1
  return 1
}
