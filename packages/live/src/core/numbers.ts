export { compareNumbers, numberKey }

// Numbers from their text, every digit kept: a JavaScript number rounds past 2^53.

import { compare, compareOrdered } from '../util/compareOrdered.js'

/** A number written with digits alone, without the zeros that change nothing: `integer` is `''` below 1. */
type Decimal = { isNegative: boolean; integer: string; fraction: string }

const DECIMAL = /^\s*([+-]?)0*(\d*)(?:\.(\d*?)0*)?\s*$/

/** `undefined` for one written another way: `1e+20`, `Infinity`. */
function decimalOf(text: string): Decimal | undefined {
  const match = DECIMAL.exec(text)
  if (!match) return undefined
  const [, sign, integer = '', fraction = ''] = match
  // There's one zero.
  return { isNegative: sign === '-' && integer + fraction !== '', integer, fraction }
}

/** The same text for equal numbers alone. */
function numberKey(text: string): string | undefined {
  const decimal = decimalOf(text)
  if (decimal) {
    const { isNegative, integer, fraction } = decimal
    const magnitude = `${integer || '0'}${fraction && `.${fraction}`}`
    if (isNegative) return `-${magnitude}`
    return magnitude
  }
  const number = finiteNumber(text)
  if (number === undefined) return undefined
  // Every digit of a whole number, as a type of exact numbers writes it.
  if (Number.isInteger(number)) return String(BigInt(number))
  return String(number)
}

function compareNumbers(a: string, b: string): -1 | 0 | 1 | undefined {
  const [x, y] = [decimalOf(a), decimalOf(b)]
  if (!x || !y) {
    // A JavaScript number rounds an integer past 2^53: SQLite's exact INTEGER against a REAL written with an exponent.
    if (isUnsafeInteger(x) || isUnsafeInteger(y)) return undefined
    return compareOrdered(finiteNumber(a), finiteNumber(b))
  }
  if (x.isNegative && y.isNegative) return compareMagnitudes(y, x)
  if (x.isNegative) return -1
  if (y.isNegative) return 1
  return compareMagnitudes(x, y)
}

function isUnsafeInteger(decimal: Decimal | undefined): boolean {
  return decimal !== undefined && !Number.isSafeInteger(Number(decimal.integer))
}

function compareMagnitudes(x: Decimal, y: Decimal): -1 | 0 | 1 {
  if (x.integer.length !== y.integer.length) return compare(x.integer.length, y.integer.length)
  if (x.integer !== y.integer) return compare(x.integer, y.integer)
  // After the point, digits compare from the left, as texts do.
  return compare(x.fraction, y.fraction)
}

function finiteNumber(text: string): number | undefined {
  const number = Number(text)
  if (!Number.isFinite(number)) return undefined
  return number
}
