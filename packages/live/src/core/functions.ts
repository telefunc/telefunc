export { scalarFunctions, ofTexts, typeOfText }
export type { ScalarFunction, Constants }

import { collationOf, lowerCase, upperCase } from './collation.js'
import { isInteger, isText, type HiddenValue, type ValueType } from './types.js'

/** The types of a parameter or a constant alone: a text's has the database's own collation. */
type Constants = { text: ValueType; integer: ValueType; boolean: ValueType }

/**
 * A function, an operator or a cast the matcher computes from a row's values as the database does; `NULL` when an
 * argument is. Given its arguments' types (`undefined`: a parameter's or a constant's, which it reads as `takes` says),
 * it tells its result's type and how to compute it (`of`, which gets `''` past its last argument): `undefined` when it
 * isn't reproduced, for these types or for some values.
 */
type ScalarFunction = (types: readonly (ValueType | undefined)[], constants: Constants) => Computation | undefined
type Computation = {
  takes: readonly ValueType[]
  returns: ValueType
  of: (a: string, b: string, c: string) => HiddenValue
}

/** A function of `count` texts, giving a value of the type `returns`; `compute` gets the type of its texts. */
function ofTexts(
  count: number,
  returns: keyof Constants,
  compute: (type: ValueType) => Computation['of'],
): ScalarFunction {
  return (types, constants) => {
    const known = types.filter((type) => type !== undefined)
    if (types.length !== count || !known.every(isText)) return undefined
    const type = typeOfText(known, constants)
    const takes = types.map(() => constants.text)
    if (returns === 'text') return { takes, returns: type, of: compute(type) }
    return { takes, returns: constants[returns], of: compute(type) }
  }
}

/** `lower()` or `upper()`. */
function inCase(convert: typeof lowerCase): ScalarFunction {
  return ofTexts(1, 'text', ({ collation }) => {
    return (text) => convert(text, collation)
  })
}

/** The type of a text computed from texts of `types`: under the collation comparing them would use, but for that of a
 *  `column` of SQLite's. */
function typeOfText(types: readonly ValueType[], { text }: Constants): ValueType {
  const collation = types.map((type) => type.collation).reduce(collationOf, text.collation)
  if (collation.source === 'column') return text
  return { ...text, collation }
}

/** An operator on integers, for a result its type holds: the widest of theirs. */
function ofIntegers(count: number, compute: (a: bigint, b: bigint) => bigint | undefined): ScalarFunction {
  return (types, { integer }) => {
    const [known = integer, ...others] = types.filter((type) => type !== undefined)
    if (types.length !== count || ![known, ...others].every(isInteger)) return undefined
    let returns = known
    for (const type of others) if (bitsOf(type) > bitsOf(returns)) returns = type
    const limit = BigInt(2) ** BigInt(bitsOf(returns) - 1)
    return {
      takes: types.map((type) => type ?? returns),
      returns,
      of: (a, b) => {
        // An integer column of SQLite's may hold a REAL.
        if (!INTEGER.test(a) || !INTEGER.test(b || '0')) return undefined
        const result = compute(BigInt(a), BigInt(b))
        if (result === undefined || result < -limit || result >= limit) return undefined
        return String(result)
      },
    }
  }
}

const INTEGER = /^-?\d+$/
const ZERO = BigInt(0)

function bitsOf({ type }: ValueType): number {
  if (type === 'int2') return 16
  if (type === 'int4') return 32
  return 64
}

const difference = ofIntegers(2, (a, b) => a - b)
const opposite = ofIntegers(1, (a) => -a)
const minus: ScalarFunction = (types, constants) => {
  if (types.length === 1) return opposite(types, constants)
  return difference(types, constants)
}
const quotient = ofIntegers(2, (a, b) => {
  if (b === ZERO) return undefined
  return a / b
})
const remainder = ofIntegers(2, (a, b) => {
  if (b === ZERO) return undefined
  return a % b
})
const magnitude = ofIntegers(1, (a) => {
  if (a < ZERO) return -a
  return a
})

/** A database's functions by name: those Postgres and SQLite compute alike, and its `own`. */
function scalarFunctions(own: Record<string, ScalarFunction>): ReadonlyMap<string, ScalarFunction> {
  return new Map([...Object.entries(ALIKE), ...Object.entries(own)])
}

const ALIKE: Record<string, ScalarFunction> = {
  lower: inCase(lowerCase),
  upper: inCase(upperCase),
  '||': ofTexts(2, 'text', () => (a, b) => a + b),
  length: ofTexts(1, 'integer', () => (text) => String([...text].length)),
  ltrim: ofTexts(1, 'text', () => (text) => text.replace(/^ +/, '')),
  rtrim: ofTexts(1, 'text', () => (text) => text.replace(/ +$/, '')),
  '+': ofIntegers(2, (a, b) => a + b),
  '-': minus,
  '*': ofIntegers(2, (a, b) => a * b),
  '/': quotient,
  '%': remainder,
  abs: magnitude,
}
