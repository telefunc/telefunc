export { Tally }

import type { Column } from '../core/catalog.js'
import { compareValues, hasCanonicalText, tupleKey, valueKey, type HiddenValue } from '../core/types.js'
import { PRECISION_BUDGET, type Row } from '../core/vocabulary.js'
import { assert } from '../util/assert.js'
import { and, FALSE, isTrue, mayBeTrue, not, NULL, or, satisfies, TRUE, type Truth } from './condition.js'
import type { OperandValue } from './operands.js'
import type { Alias } from './readShape.js'
import type { ColumnAggregate, Comparison, SetTree, TallyShape } from './tallyShape.js'

/** How many matching rows of `source` have some values (`texts`, the source's columns): at least `lo`, at most `hi`.
 *  A change may be counted already, by the counts query that ran after the read, or not: an insert raises `hi`, a
 *  delete lowers `lo`. A change seen twice only widens the range. */
type Count = { source: number; texts: (string | null)[]; lo: number; hi: number }

/** A group of an aggregate, or an output row of a set operation: its values, its counts by source and the other
 *  columns, and its hidden columns when the read returned it. */
type Group = { texts: (string | null)[]; counts: Map<string, Count>; shown?: HiddenValue[] }

/** How many rows of a group have a value of one column: its text, the first of several equal ones (`severalTexts`). */
type ValueCount = { text: string; severalTexts: boolean; lo: number; hi: number }

/** Where a row is counted. */
type Place = { group: string; entry: string; source: number; texts: (string | null)[] }

const UNKNOWN = TRUE | FALSE | NULL

const INTEGER = /^-?\d+$/
/** A whole number's text: an integer's, or a REAL's as SQLite prints a bound number (`9.0`), equal to that integer. */
const WHOLE = /^(-?\d+)(?:\.0+)?$/
const ZERO = BigInt(0)

/** The fewest counts a tally may grow to before it re-anchors (`Tally.maxCounts`). */
const MIN_MAX_COUNTS = 1_000

/** The counts of a tally read, and what the read returned: decides whether a change can alter its result. */
class Tally {
  private readonly shape: TallyShape
  private readonly operands: readonly OperandValue[]
  /** The columns a group shows a value of, whose equal values may show differently (`1.0` and `1.00`): its own, and
   *  those of its `min` and `max`. */
  private readonly shownAsText: Set<number>
  private readonly groups = new Map<string, Group>()
  private counts = 0
  /** Counts aren't dropped once down to 0: a change may be counted already (`Count`), so the count may be wrong. Past
   *  this many, twice those the counts query gave (within `MIN_MAX_COUNTS` and `PRECISION_BUDGET`), the read goes stale
   *  once, and its refetch counts afresh. */
  private maxCounts = Number.POSITIVE_INFINITY

  /** `undefined` when the counts can't be keyed, or there are too many to keep. */
  static of(
    shape: TallyShape,
    operands: readonly OperandValue[],
    hiddenRows: HiddenValue[][],
    countRows: (string | null)[][],
  ): Tally | undefined {
    if (countRows.length > PRECISION_BUDGET) return undefined
    const tally = new Tally(shape, operands)
    for (const [json, count] of countRows) {
      assert(typeof json === 'string')
      const [source, ...values] = JSON.parse(json) as [string, ...(string | number | null)[]]
      // A number is a value of another class than its column's (`Dialect.text()`): unknown.
      const place = tally.placeOf(
        Number(source),
        values.map((v) => (typeof v === 'number' ? undefined : v)),
      )
      if (!place) return undefined
      const counted = tally.countAt(place)
      counted.lo += Number(count)
      counted.hi += Number(count)
    }
    tally.maxCounts = Math.max(MIN_MAX_COUNTS, Math.min(2 * tally.counts, PRECISION_BUDGET))
    const { columns, groupColumns } = tally.sourceAt(0)
    const shownHidden = shape.rule.kind === 'set' ? columns.map((_, i) => i) : shape.rule.groupHidden
    for (const row of hiddenRows) {
      const texts = shownHidden.map((i) => row[i])
      const key = tupleKey(columns.slice(0, groupColumns), texts)
      if (key === undefined) return undefined
      // `tupleKey()` keyed each: none is unknown.
      tally.groupAt(key, texts as (string | null)[]).shown = row
    }
    return tally
  }

  private constructor(shape: TallyShape, operands: readonly OperandValue[]) {
    this.shape = shape
    this.operands = operands
    const { rule } = shape
    let shown: number[] = []
    if (rule.kind === 'groups') {
      const extremes = rule.outputs.filter(({ aggregate }) => aggregate.kind !== 'countDistinct')
      shown = [...rule.groupHidden, ...extremes.map(({ aggregate }) => aggregate.column)]
    }
    this.shownAsText = new Set(shown.filter((column) => !hasCanonicalText(this.columnAt(column))))
  }

  /** Counts a change to a row of `alias`: `old` and `now` when they may match, `surely` when both surely do; `several`
   *  when every row matching `old` (the columns it has) may be gone. Whether the result can differ from what the read
   *  returned. */
  changed(
    alias: Alias,
    { old, now, surely, several }: { old?: Row; now?: Row; surely: boolean; several: boolean },
  ): boolean {
    const { rule } = this.shape
    const touched: string[] = []
    for (const [source, { alias: sourceAlias, columns }] of this.shape.sources.entries()) {
      if (sourceAlias !== alias) continue
      if (several) {
        // A change to several rows tells what they had in common.
        assert(old)
        touched.push(...this.dropAll(source, old))
        continue
      }
      const before =
        old &&
        this.placeOf(
          source,
          columns.map((c) => old[c.name]),
        )
      const after =
        now &&
        this.placeOf(
          source,
          columns.map((c) => now[c.name]),
        )
      if ((old && !before) || (now && !after)) return true
      // Counted where it was.
      if (surely && before && samePlace(before, after)) {
        this.countAt(before)
        const group = this.groups.get(before.group)
        assert(group)
        // The database may take the value it shows from another of its rows.
        if (rule.kind === 'groups' && (rule.otherColumns || this.showsAnyOfSeveral(group))) touched.push(before.group)
        continue
      }
      if (before) {
        const counted = this.countAt(before)
        counted.lo = Math.max(0, counted.lo - 1)
        touched.push(before.group)
      }
      if (after) {
        this.countAt(after).hi++
        touched.push(after.group)
      }
    }
    if (this.counts > this.maxCounts) return true
    return touched.some((key) => {
      const group = this.groups.get(key)
      assert(group)
      return this.mayDiffer(group)
    })
  }

  /** Every count of `source` whose values `row` may have can be down to 0; returns the groups `row` may be in. */
  private dropAll(source: number, row: Row): string[] {
    const { columns, groupColumns } = this.sourceAt(source)
    const touched: string[] = []
    for (const [key, group] of this.groups) {
      if (!mayHave(row, columns.slice(0, groupColumns), group.texts)) continue
      touched.push(key)
      for (const count of group.counts.values()) {
        const rest = count.texts.slice(groupColumns)
        if (count.source === source && mayHave(row, columns.slice(groupColumns), rest)) count.lo = 0
      }
    }
    return touched
  }

  private mayDiffer(group: Group): boolean {
    const { shown } = group
    const counts = [...group.counts.values()]
    const { rule } = this.shape
    const differs = (present: Truth) => (shown ? !isTrue(present) : mayBeTrue(present))
    if (rule.kind === 'set') return differs(member(rule.tree, counts))
    let present = rule.grouped ? presence(total(counts)) : TRUE
    for (const test of rule.having) present = and(present, this.holds(test, counts))
    if (differs(present)) return true
    if (!shown) return false
    if (rule.otherAggregates || rule.otherColumns || this.showsAnyOfSeveral(group)) return true
    return rule.outputs.some(({ aggregate, hidden }) => {
      const value = shown[hidden]
      assert(value !== undefined)
      return !this.surelyEquals(aggregate, counts, value)
    })
  }

  private holds(test: Comparison, counts: Count[]): Truth {
    const { aggregate, operator, operand } = test
    const text = this.operands[operand]
    if (text === null) return NULL
    if (typeof text !== 'string') return UNKNOWN
    const holds = (order: number) => (satisfies(operator, order as -1 | 0 | 1) ? TRUE : FALSE)
    if (aggregate.kind === 'count' || aggregate.kind === 'countDistinct') {
      const range = aggregate.kind === 'count' ? total(counts) : this.distinct(aggregate.column, counts)
      return countHolds(range, text, holds)
    }
    if (aggregate.kind === 'sum') return sumHolds(sumOf(aggregate.column, counts), text, holds)
    const extreme = this.extreme(aggregate, counts)
    if (!extreme) return UNKNOWN
    if (extreme.value === null) return NULL
    const order = compareValues(extreme.value, text, this.columnOf(aggregate))
    return order === undefined ? TRUE | FALSE : holds(order)
  }

  private surelyEquals(aggregate: ColumnAggregate, counts: Count[], shown: string | null): boolean {
    if (aggregate.kind === 'countDistinct') {
      const { lo, hi } = this.distinct(aggregate.column, counts)
      return lo === hi && String(lo) === shown
    }
    const extreme = this.extreme(aggregate, counts)
    if (!extreme || extreme.value === null || shown === null) return extreme?.value === shown
    return compareValues(extreme.value, shown, this.columnOf(aggregate)) === 0
  }

  /** Whether rows had a value `group` shows as different texts. */
  private showsAnyOfSeveral(group: Group): boolean {
    const { rule } = this.shape
    if (rule.kind === 'set' || this.shownAsText.size === 0) return false
    const counts = [...group.counts.values()]
    const [first] = counts
    if (rule.groupHidden.some((i) => counts.some((c) => c.texts[i] !== first?.texts[i]))) return true
    return rule.outputs.some(({ aggregate }) => {
      if (!this.shownAsText.has(aggregate.column)) return false
      return aggregate.kind !== 'countDistinct' && this.extreme(aggregate, counts)?.severalTexts
    })
  }

  /** The `min` or `max`, when it can only be one value; `severalTexts`, when rows had it as different texts. */
  private extreme(
    aggregate: ColumnAggregate,
    counts: Count[],
  ): { value: string | null; severalTexts: boolean } | undefined {
    const column = this.columnOf(aggregate)
    const sign = aggregate.kind === 'max' ? 1 : -1
    const beats = (a: string, b: string) => {
      const order = compareValues(a, b, column)
      return order === undefined ? undefined : order * sign > 0
    }
    const values = this.values(aggregate.column, counts)
    let possible = false
    let best: ValueCount | undefined
    for (const v of values.values()) {
      if (v.hi <= 0) continue
      possible = true
      if (v.lo <= 0) continue
      best ??= v
      const better = beats(v.text, best.text)
      if (better === undefined) return undefined
      if (better) best = v
    }
    if (!best) return possible ? undefined : { value: null, severalTexts: false }
    // A value that may still be there and would win leaves it open.
    for (const v of values.values()) if (v.hi > 0 && v !== best && beats(v.text, best.text) !== false) return undefined
    return { value: best.text, severalTexts: best.severalTexts }
  }

  /** How many distinct values `count(DISTINCT)` may count. */
  private distinct(column: number, counts: Count[]): { lo: number; hi: number } {
    let lo = 0
    let hi = 0
    for (const v of this.values(column, counts).values()) {
      if (v.lo > 0) lo++
      if (v.hi > 0) hi++
    }
    return { lo, hi }
  }

  /** The non-`NULL` values of `column` in a group, by key, with their counts. */
  private values(column: number, counts: Count[]): Map<string, ValueCount> {
    const values = new Map<string, ValueCount>()
    const type = this.columnAt(column)
    for (const { texts, lo, hi } of counts) {
      const text = texts[column]
      if (text === null || text === undefined) continue
      const key = valueKey(text, type)
      assert(key !== undefined)
      const value = values.get(key) ?? { text, severalTexts: false, lo: 0, hi: 0 }
      value.severalTexts ||= value.text !== text
      value.lo += lo
      value.hi += hi
      values.set(key, value)
    }
    return values
  }

  private columnOf(aggregate: ColumnAggregate): Column {
    return this.columnAt(aggregate.column)
  }

  /** The column `column` of the first source. */
  private columnAt(column: number): Column {
    const type = this.sourceAt(0).columns[column]
    assert(type)
    return type
  }

  /** The source `index` of the shape, as a count names it. */
  private sourceAt(index: number): TallyShape['sources'][number] {
    const source = this.shape.sources[index]
    assert(source)
    return source
  }

  private placeOf(source: number, texts: HiddenValue[]): Place | undefined {
    if (texts.some((t) => t === undefined)) return undefined
    const { columns, groupColumns } = this.sourceAt(source)
    const group = tupleKey(columns.slice(0, groupColumns), texts.slice(0, groupColumns))
    const rest = tupleKey(columns.slice(groupColumns), texts.slice(groupColumns))
    if (group === undefined || rest === undefined) return undefined
    const shownTexts = texts.filter((_, column) => this.shownAsText.has(column))
    const entry = `${source}:${rest}${JSON.stringify(shownTexts)}`
    return { group, entry, source, texts: texts as (string | null)[] }
  }

  private groupAt(key: string, texts: (string | null)[]): Group {
    let group = this.groups.get(key)
    if (!group) {
      group = { texts, counts: new Map() }
      this.groups.set(key, group)
    }
    return group
  }

  private countAt({ group, entry, source, texts }: Place): Count {
    const { counts } = this.groupAt(group, texts.slice(0, this.sourceAt(source).groupColumns))
    let count = counts.get(entry)
    if (!count) {
      count = { source, texts, lo: 0, hi: 0 }
      counts.set(entry, count)
      this.counts++
    }
    return count
  }
}

function samePlace(a: Place | undefined, b: Place | undefined): boolean {
  return a !== undefined && b !== undefined && a.group === b.group && a.entry === b.entry
}

/** How a count from `lo` to `hi` compares with `text` (`holds`): as the ends do, or as `text` itself when it's between
 *  them. */
function countHolds({ lo, hi }: { lo: number; hi: number }, text: string, holds: (order: number) => Truth): Truth {
  const n = Number(text)
  if (!Number.isFinite(n)) return UNKNOWN
  const orders = [Math.sign(lo - n), Math.sign(hi - n), ...(lo < n && n < hi && Number.isInteger(n) ? [0] : [])]
  return orders.reduce<Truth>((truth, order) => truth | holds(order), 0)
}

/** As `countHolds()`, for the `sumOf()` integers. */
function sumHolds(sum: ReturnType<typeof sumOf>, text: string, holds: (order: number) => Truth): Truth {
  const whole = WHOLE.exec(text)
  if (!sum || !whole) return UNKNOWN
  if (sum.rows.hi === 0) return NULL
  const [, digits] = whole
  assert(digits !== undefined)
  const n = BigInt(digits)
  const sign = (x: bigint) => (x < ZERO ? -1 : x > ZERO ? 1 : 0)
  const orders = [sign(sum.lo - n), sign(sum.hi - n), ...(sum.lo < n && n < sum.hi ? [0] : [])]
  // Without a value counted, the sum is `NULL`.
  return orders.reduce<Truth>((truth, order) => truth | holds(order), sum.rows.lo === 0 ? NULL : 0)
}

/** Whether a set operation's output row is in its result. */
function member(tree: SetTree, counts: Count[]): Truth {
  if (typeof tree === 'number') return presence(total(counts.filter((c) => c.source === tree)))
  const left = member(tree.left, counts)
  const right = member(tree.right, counts)
  if (tree.op === 'union') return or(left, right)
  return and(left, tree.op === 'intersect' ? right : not(right))
}

/** The least and the most `sum()` of a group's integers in `column` its counts allow, and how many rows have a value
 *  that isn't `NULL`; `undefined` when one isn't an integer. */
function sumOf(
  column: number,
  counts: Count[],
): { lo: bigint; hi: bigint; rows: { lo: number; hi: number } } | undefined {
  const sum = { lo: ZERO, hi: ZERO, rows: { lo: 0, hi: 0 } }
  for (const { texts, lo, hi } of counts) {
    const text = texts[column]
    if (text === null) continue
    if (text === undefined || !INTEGER.test(text)) return undefined
    const value = BigInt(text)
    // A value below 0 adds the least when the most rows have it.
    const [fewest, most] = [value * BigInt(lo), value * BigInt(hi)]
    sum.lo += value < ZERO ? most : fewest
    sum.hi += value < ZERO ? fewest : most
    sum.rows.lo += lo
    sum.rows.hi += hi
  }
  return sum
}

function presence({ lo, hi }: { lo: number; hi: number }): Truth {
  return lo > 0 ? TRUE : hi === 0 ? FALSE : TRUE | FALSE
}

function total(counts: Count[]): { lo: number; hi: number } {
  return counts.reduce((sum, c) => ({ lo: sum.lo + c.lo, hi: sum.hi + c.hi }), { lo: 0, hi: 0 })
}

/** Whether `row`, of which some columns may be unknown, may have the values `texts` of `columns`. */
function mayHave(row: Row, columns: Column[], texts: (string | null)[]): boolean {
  return texts.every((b, i) => {
    const column = columns[i]
    assert(column)
    const a = row[column.name]
    if (a === undefined) return true
    return a === null || b === null ? a === b : valueKey(a, column) === valueKey(b, column)
  })
}
