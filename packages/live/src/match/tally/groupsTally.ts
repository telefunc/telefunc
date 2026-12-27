export { GroupsTally }

import { getOrCreate } from 'telefunc/__internal'
import type { Column } from '../../core/catalog.js'
import { keyOf, tupleKey, type HiddenValue } from '../../core/types.js'
import type { Row } from '../../core/vocabulary.js'
import { assert } from '../../util/assert.js'
import { satisfies } from '../condition.js'
import type { OperandValue } from '../operands.js'
import type { Alias } from '../readShape.js'
import { and, FALSE, isTrue, mayBeTrue, NULL, TRUE, UNKNOWN, type Truth } from '../truth.js'
import { Growth } from './growth.js'
import { keptOf, type Kept } from './measures.js'
import { countCompared, presenceOf, type Holds, type Range } from './range.js'
import { mayHave, type CountedRows, type RowChange } from './rows.js'
import type { GroupsShape, Test } from './shape.js'
import type { Tally } from './tally.js'

/** A group: its rows, what each measure keeps of them, and its hidden columns when the read returned it. */
type Group = {
  texts: HiddenValue[]
  /** Rows have its values as different texts (`1.0` and `1.00`): which ones are shown isn't told. */
  isVaried: boolean
  rows: Range
  kept: Kept[]
  shown?: HiddenValue[]
}

/** A row as its group counts it: the text each measure reads. */
type Placed = { group: Group; values: (string | null)[] }

/** The tally of a grouped (or whole-table) aggregate. */
class GroupsTally implements Tally {
  private readonly shape: GroupsShape
  private readonly operands: readonly OperandValue[]
  private readonly groups = new Map<string, Group>()
  private readonly growth = new Growth()

  static of(
    shape: GroupsShape,
    operands: readonly OperandValue[],
    hiddenRows: HiddenValue[][],
    counts: CountedRows[],
  ): GroupsTally | undefined {
    const tally = new GroupsTally(shape, operands)
    const { length } = shape.groupBy
    for (const { part, texts, rows } of counts) {
      const group = tally.groupOf(texts.slice(0, length))
      if (!group) return undefined
      const measure = shape.measures[part - 1]
      if (!measure) {
        group.rows.lo += rows
        group.rows.hi += rows
        continue
      }
      const value = texts[length]
      if (value === undefined || keyOf(value, measure.column) === undefined) return undefined
      group.kept[part - 1]?.seed(value, rows)
    }
    tally.growth.start()
    for (const row of hiddenRows) {
      const group = tally.groupOf(row.slice(0, length))
      if (!group) return undefined
      group.shown = row
    }
    return tally
  }

  private constructor(shape: GroupsShape, operands: readonly OperandValue[]) {
    this.shape = shape
    this.operands = operands
  }

  changed(_alias: Alias, { old, now, surely, several }: RowChange): boolean {
    if (several) {
      assert(old)
      return this.mayLeave(old)
    }
    const [before, after] = [old && this.placed(old), now && this.placed(now)]
    if ((old && !before) || (now && !after)) return true
    if (surely && before && after && before.group === after.group) {
      this.stays(before, after)
      return this.growth.isOver || this.mayDiffer(after.group, false)
    }
    if (before) leaves(before)
    if (after) enters(after)
    const touched = [before, after].flatMap((placed) => placed?.group ?? [])
    return this.growth.isOver || touched.some((group) => this.mayDiffer(group, true))
  }

  /** A row stays in its group, with other values. */
  private stays({ group, values: old }: Placed, { values: now }: Placed): void {
    for (const [i, { column }] of this.shape.measures.entries()) {
      const [before = null, after = null] = [old[i], now[i]]
      if (before === after) continue
      if (keyOf(before, column) !== keyOf(after, column)) group.kept[i]?.leave(before)
      group.kept[i]?.enter(after)
    }
  }

  /** Every row having what `row` tells may be gone. */
  private mayLeave(row: Row): boolean {
    const { groupBy, measures } = this.shape
    const touched = [...this.groups.values()].filter(({ texts }) => mayHave(row, groupBy, texts))
    for (const { rows, kept } of touched) {
      rows.lo = 0
      for (const [i, { column }] of measures.entries()) kept[i]?.mayLeave(row[column.name])
    }
    return touched.some((group) => this.mayDiffer(group, true))
  }

  /** Whether the result can show `group` otherwise than the read did; `moved`: a row entered or left it. */
  private mayDiffer(group: Group, moved: boolean): boolean {
    const { shown } = group
    const { groupBy, having, outputs, otherAggregates, otherColumns } = this.shape
    const isThere = groupBy.length === 0 || group.kept.some((kept) => kept.hasRow())
    let present = isThere ? TRUE : presenceOf(group.rows)
    for (const test of having) present = and(present, this.holds(test, group))
    if (!shown) return mayBeTrue(present)
    if (!isTrue(present) || group.isVaried || otherColumns || (moved && otherAggregates)) return true
    return outputs.some(({ measure, hidden }) => {
      const value = shown[hidden]
      return value === undefined || !group.kept[measure]?.equals(value)
    })
  }

  private holds({ measure, operator, operand }: Test, { rows, kept }: Group): Truth {
    const text = this.operands[operand]
    if (text === null) return NULL
    if (typeof text !== 'string') return UNKNOWN
    const holds: Holds = (order) => (satisfies(operator, order) ? TRUE : FALSE)
    if (measure === 'rows') return countCompared(rows, text, holds)
    return kept[measure]?.compared(text, holds) ?? UNKNOWN
  }

  private placed(row: Row): Placed | undefined {
    const { groupBy, measures } = this.shape
    const group = this.groupOf(groupBy.map(({ name }) => row[name]))
    const values: (string | null)[] = []
    for (const { column } of measures) {
      const text = row[column.name]
      if (text === undefined || keyOf(text, column) === undefined) return undefined
      values.push(text)
    }
    return group && { group, values }
  }

  private groupOf(texts: HiddenValue[]): Group | undefined {
    const { groupBy, measures } = this.shape
    const key = tupleKey(groupBy, texts)
    if (key === undefined) return undefined
    const group = getOrCreate(this.groups, key, () => {
      this.growth.add()
      const kept = measures.map((measure) => keptOf(measure, this.operands, this.growth))
      return { texts, isVaried: false, rows: { lo: 0, hi: 0 }, kept }
    })
    group.isVaried ||= texts.some((text, i) => text !== group.texts[i])
    return group
  }
}

function leaves({ group, values }: Placed): void {
  group.rows.lo = Math.max(0, group.rows.lo - 1)
  for (const [i, value] of values.entries()) group.kept[i]?.leave(value)
}

function enters({ group, values }: Placed): void {
  group.rows.hi++
  for (const [i, value] of values.entries()) group.kept[i]?.enter(value)
}
