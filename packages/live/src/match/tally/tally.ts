export { tallyOf }
export type { Tally }

import type { HiddenValue } from '../../core/types.js'
import { PRECISION_BUDGET, type Rows } from '../../core/vocabulary.js'
import { assert } from '../../util/assert.js'
import type { OperandValue } from '../operands.js'
import type { Alias } from '../readShape.js'
import { GroupsTally } from './groupsTally.js'
import type { RowChange } from './rows.js'
import { SetTally } from './setTally.js'
import type { TallyShape } from './shape.js'

/** The counts of a tally read, and what the read returned: decides whether a change can alter its result. */
type Tally = {
  /** Counts a change to a row of `alias`: whether the result can differ from what the read returned. */
  changed(alias: Alias, change: RowChange): boolean
}

/** The tally of a read that returned `hiddenRows`; `undefined` when its counts can't be keyed or are too many. */
function tallyOf(
  shape: TallyShape,
  operands: readonly OperandValue[],
  hiddenRows: HiddenValue[][],
  countRows: Rows,
): Tally | undefined {
  if (countRows.length > PRECISION_BUDGET) return undefined
  const counts = countRows.map(([json, count]) => {
    assert(typeof json === 'string')
    const [part, ...values] = JSON.parse(json) as [string, ...(string | number | null)[]]
    const texts = values.map((value) => {
      // A number is a value of another class than its column's (`Dialect.text()`): unknown.
      if (typeof value === 'number') return undefined
      return value
    })
    return { part: Number(part), texts, rows: Number(count) }
  })
  if (shape.kind === 'set') return SetTally.of(shape, hiddenRows, counts)
  return GroupsTally.of(shape, operands, hiddenRows, counts)
}
