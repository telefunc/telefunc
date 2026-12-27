export { TRUE, FALSE, NULL, UNKNOWN, and, or, not, mapTruth, trueIf, mayBeTrue, isTrue }
export type { Truth }

/** The SQL truth values a condition may take on a row, as bits: `TRUE`, `FALSE`, `NULL`. Several bits are set when
 *  the outcome can't be told from the row (an unknown column, an operator not reproduced here). */
type Truth = number
const TRUE = 1
const FALSE = 2
const NULL = 4
const UNKNOWN = TRUE | FALSE | NULL

function trueIf(holds: boolean): Truth {
  if (holds) return TRUE
  return FALSE
}

function mayBeTrue(truth: Truth): boolean {
  return (truth & TRUE) !== 0
}

function isTrue(truth: Truth): boolean {
  return truth === TRUE
}

function and(a: Truth, b: Truth): Truth {
  return combine(a, b, (x, y) => {
    if (x === FALSE || y === FALSE) return FALSE
    if (x === NULL || y === NULL) return NULL
    return TRUE
  })
}

function or(a: Truth, b: Truth): Truth {
  return combine(a, b, (x, y) => {
    if (x === TRUE || y === TRUE) return TRUE
    if (x === NULL || y === NULL) return NULL
    return FALSE
  })
}

function not(a: Truth): Truth {
  return mapTruth(a, (x) => {
    if (x === NULL) return NULL
    return trueIf(x === FALSE)
  })
}

function combine(a: Truth, b: Truth, op: (x: number, y: number) => number): Truth {
  let result = 0
  for (const x of [TRUE, FALSE, NULL]) {
    if (!(a & x)) continue
    for (const y of [TRUE, FALSE, NULL]) if (b & y) result |= op(x, y)
  }
  return result
}

function mapTruth(a: Truth, op: (x: number) => number): Truth {
  let result = 0
  for (const x of [TRUE, FALSE, NULL]) if (a & x) result |= op(x)
  return result
}
