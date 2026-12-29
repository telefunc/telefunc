export { presenceOf, countCompared, comparedBetween }
export type { Range, Holds }

import { compare } from '../../util/compareOrdered.js'
import { FALSE, TRUE, UNKNOWN, type Truth } from '../truth.js'

/** From `lo` to `hi` rows: a change may be counted already, so an insert only raises `hi`, a delete lowers `lo`. */
type Range = { lo: number; hi: number }

/** Whether a comparison holds, by how its left side compares with its right. */
type Holds = (order: -1 | 0 | 1) => Truth

/** Whether there is a row. */
function presenceOf({ lo, hi }: Range): Truth {
  if (lo > 0) return TRUE
  if (hi === 0) return FALSE
  return TRUE | FALSE
}

/** Whether a count of `range` compares with `text` as `holds` asks. */
function countCompared({ lo, hi }: Range, text: string, holds: Holds): Truth {
  const n = Number(text)
  if (!Number.isFinite(n)) return UNKNOWN
  return comparedBetween({ lo, hi }, n, Number.isInteger(n), holds)
}

/** Whether a number from `lo` to `hi` compares with `n` as `holds` asks; `mayBe`: it may be `n` itself between them. */
function comparedBetween<N extends number | bigint>(
  { lo, hi }: { lo: N; hi: N },
  n: N,
  mayBe: boolean,
  holds: Holds,
): Truth {
  const ends = holds(compare(lo, n)) | holds(compare(hi, n))
  if (mayBe && lo < n && n < hi) return ends | holds(0)
  return ends
}
