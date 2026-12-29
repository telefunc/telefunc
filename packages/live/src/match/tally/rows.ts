export { mayHave }
export type { CountedRows, RowChange }

import type { Column } from '../../core/catalog.js'
import { keyOf, type HiddenValue } from '../../core/types.js'
import type { Row } from '../../core/vocabulary.js'
import { assert } from '../../util/assert.js'

/** A row of a counts query (`countsQuery()`): how many rows its `part` found having `texts`. */
type CountedRows = { part: number; texts: HiddenValue[]; rows: number }

/** `old` and `now` when they may match, `surely` when both do; `several`: every row like `old` may be gone. */
type RowChange = { old?: Row; now?: Row; surely: boolean; several: boolean }

/** Whether `row`, of which some columns may be unknown, may have the values `texts` of `columns`. */
function mayHave(row: Row, columns: Column[], texts: HiddenValue[]): boolean {
  return columns.every((column, i) => {
    const text = row[column.name]
    assert(i < texts.length)
    return text === undefined || keyOf(text, column) === keyOf(texts[i], column)
  })
}
