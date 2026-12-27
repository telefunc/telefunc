export {
  compareValues,
  sameValue,
  valueKey,
  keyOf,
  tupleKey,
  hasCanonicalText,
  likeable,
  compareAlike,
  commonType,
  isOneFamily,
}
export { isJson, isText, isInteger, numberKey, paramText }
export type { ValueType, HiddenValue }

import { assert } from '../util/assert.js'
import { collationOf, foldAscii, sameEquality, type Collation } from './collation.js'

/** A type, as the matcher compares its values. */
type ValueType = {
  /** `pg_type.typcategory`: N numeric, S string, B boolean, D date/time, U user-defined, E enum, A array, ... */
  category: string
  type: string
  /** Its name as SQL, schema-qualified, without modifiers (`pg_catalog.bpchar`): what an untyped value compared with it
   *  is read as. */
  sqlType: string
  /** The type after domains, through domains over domains, `[schema, name]` (`['pg_catalog', 'numeric']`): a typed
   *  operand, a cast or a number, is compared with it only when it has this type after domains too. */
  base: readonly [schema: string, name: string]
  /** An array's elements' type. */
  element?: ValueType
  /** An enum's values, in their order. */
  labels?: readonly string[]
  /** A `char(n)`'s `n`. Postgres pads its values with spaces to that length, and their text form drops the padding. */
  charLength?: number
  /** Of no use for a type whose values aren't texts. */
  collation: Collation
}

/** A value of a read's hidden column: its text, `null`, or `undefined` when unknown. */
type HiddenValue = string | null | undefined
/** A date and time's fields, as written. */
type DateTime = Record<'year' | 'month' | 'day' | 'hour' | 'minute' | 'second', string>

/** How the matcher reproduces what the database does with the values of one category of types (`Column.category`),
 *  from their text form. Where it can't reproduce it exactly, a comparison or a key is `undefined`: the caller then
 *  takes it as possibly true either way. */
type TypeSemantics = {
  compare(a: string, b: string, column: ValueType): -1 | 0 | 1 | undefined
  /** A string equal for two values exactly when the database calls them equal (an index key). */
  key(text: string, column: ValueType): string | undefined
  /** Equal values always have the same text (`1.0` and `1.00` are equal `numeric`s). */
  canonical(column: ValueType): boolean
  /** `LIKE` matches the values as their text. */
  likeable(column: ValueType): boolean
}

const INTEGER_TYPES = new Set(['int2', 'int4', 'int8', 'integer'])
const DATE_TIME_TYPES = new Set(['timestamptz', 'timestamp', 'date'])

/** The string types whose values compare as their text under their collation, after domains: an extension's own
 *  (`citext`) may call different strings equal. SQLite's `text` is a column's affinity. */
const TEXT_TYPES = new Set([
  'pg_catalog.text',
  'pg_catalog.varchar',
  'pg_catalog.bpchar',
  'pg_catalog.name',
  'pg_catalog.char',
  'main.text',
])

/** By `Column.category`: N numeric, B boolean, D date/time, S string, U user-defined, E enum. */
const SEMANTICS: Record<string, TypeSemantics> = {
  N: {
    compare: compareNumbers,
    key: numberKey,
    canonical: (column) => INTEGER_TYPES.has(column.type),
    likeable: () => false,
  },
  B: {
    compare: (a, b) => compareOrdered(parseBoolean(a), parseBoolean(b)),
    key: (text) => parseBoolean(text)?.toString(),
    canonical: () => true,
    likeable: () => false,
  },
  D: {
    compare: (a, b, { type }) => compareOrdered(dateTimeOf(a, type), dateTimeOf(b, type)),
    key: (text, { type }) => dateTimeOf(text, type)?.toString(),
    canonical: (column) => DATE_TIME_TYPES.has(column.type),
    likeable: () => false,
  },
  S: {
    compare(a, b, column) {
      const [x, y] = [textKey(a, column), textKey(b, column)]
      if (x === undefined || y === undefined) return undefined
      if (x === y) return 0
      return column.collation.orderable ? compareCodePoints(x, y) : equalityOnly(x, y)
    },
    key: textKey,
    canonical: (column) => asText(column) && !column.collation.foldsAscii,
    likeable: asText,
  },
  U: {
    compare: (a, b, { type }) => (type === 'uuid' ? compareOrdered(a.toLowerCase(), b.toLowerCase()) : undefined),
    key: (text, { type }) => (type === 'uuid' ? text.toLowerCase() : undefined),
    canonical: (column) => column.type === 'uuid',
    likeable: () => false,
  },
  E: {
    compare: (a, b, { labels }) => (a === b ? 0 : compareOrdered(positionIn(labels, a), positionIn(labels, b))),
    key: (text) => text,
    canonical: () => true,
    likeable: () => false,
  },
}

/** The other categories: nothing is reproduced. */
const UNKNOWN: TypeSemantics = {
  compare: () => undefined,
  key: () => undefined,
  canonical: () => false,
  likeable: () => false,
}

/** Compares two values in Postgres's text form the way Postgres compares them. */
function compareValues(a: string, b: string, column: ValueType): -1 | 0 | 1 | undefined {
  return semanticsOf(column).compare(a, b, column)
}

/** Whether two values are equal; `undefined` when that can't be told. */
function sameValue(a: string, b: string, column: ValueType): boolean | undefined {
  const order = compareValues(a, b, column)
  if (order !== undefined) return order === 0
  // Values of a type whose text is canonical differ when their texts do, in whatever order they sort.
  return a !== b && hasCanonicalText(column) ? false : undefined
}

function valueKey(text: string, column: ValueType): string | undefined {
  return semanticsOf(column).key(text, column)
}

/** `valueKey()` of a value that may be `NULL`, its own key, or unknown. */
function keyOf(text: HiddenValue, column: ValueType): HiddenValue {
  return typeof text === 'string' ? valueKey(text, column) : text
}

function hasCanonicalText(column: ValueType): boolean {
  return semanticsOf(column).canonical(column)
}

function likeable(column: ValueType): boolean {
  return semanticsOf(column).likeable(column)
}

function semanticsOf(column: ValueType): TypeSemantics {
  return SEMANTICS[column.category] ?? UNKNOWN
}

/** Whether a string `column`'s values compare as their text does, ASCII letters folded where its collation does. */
function asText(column: ValueType): boolean {
  return column.collation.deterministic && isText(column)
}

function textKey(text: string, column: ValueType): string | undefined {
  if (!asText(column)) return undefined
  return column.collation.foldsAscii ? foldAscii(text) : text
}

/** A key equal for two rows exactly when Postgres calls their values equal; `undefined` when it can't be told. */
function tupleKey(columns: readonly ValueType[], texts: readonly HiddenValue[]): string | undefined {
  const keys: (string | null)[] = []
  for (const [i, column] of columns.entries()) {
    const key = keyOf(texts[i], column)
    if (key === undefined) return undefined
    keys.push(key)
  }
  return JSON.stringify(keys)
}

/** Whether `a = b` compares the values as each column compares its own: then a value of one is a value of the other
 *  (`numeric` and `float8` compare as `float8`; SQLite compares with the left column's collation). */
function compareAlike(a: ValueType, b: ValueType): boolean {
  return isOneFamily(a.base, b.base) && sameEquality(a.collation, b.collation)
}

/** Whether values of two types, after domains, compare across each other as within each. */
function isOneFamily(a: ValueType['base'], b: ValueType['base']): boolean {
  return family(a) === family(b)
}

/** Types whose values compare across each other as within each: Postgres's exact numbers, its text of either kind (not
 *  `bpchar`, which ignores trailing spaces), SQLite's numbers. */
const FAMILIES = new Map([
  ['pg_catalog.int2', 'pg_catalog.numeric'],
  ['pg_catalog.int4', 'pg_catalog.numeric'],
  ['pg_catalog.int8', 'pg_catalog.numeric'],
  ['pg_catalog.varchar', 'pg_catalog.text'],
  ['main.integer', 'main.numeric'],
  ['main.real', 'main.numeric'],
])

function family(base: ValueType['base']): string {
  const name = base.join('.')
  return FAMILIES.get(name) ?? name
}

/** The type two values compare as, `a` the left one's: `undefined` when it isn't known. */
function commonType(a: ValueType, b: ValueType): ValueType | undefined {
  if (!isOneFamily(a.base, b.base)) return undefined
  return { ...a, collation: collationOf(a.collation, b.collation) }
}

/** Whether `type` is Postgres's `json` or `jsonb`, after domains. */
function isJson({ base: [schema, name] }: ValueType): boolean {
  return schema === 'pg_catalog' && (name === 'json' || name === 'jsonb')
}

/** Whether `type` is one of `TEXT_TYPES`. */
function isText({ base }: ValueType): boolean {
  return TEXT_TYPES.has(base.join('.'))
}

function isInteger({ base: [, name] }: ValueType): boolean {
  return INTEGER_TYPES.has(name)
}

/** The text Postgres receives for a bound parameter, or `undefined` when it isn't a plain scalar. */
function paramText(value: unknown): string | null | undefined {
  if (value === null || value === undefined) return null
  if (typeof value === 'string') return value
  if (typeof value === 'number' || typeof value === 'bigint') return String(value)
  if (typeof value === 'boolean') return value ? 'true' : 'false'
  if (value instanceof Date) return Number.isNaN(value.getTime()) ? undefined : value.toISOString()
  return undefined
}

// Different text means different values only for types whose text form is canonical.
function equalityOnly(a: string, b: string): 0 | undefined {
  return a === b ? 0 : undefined
}

function compareOrdered<T extends string | number | bigint>(
  a: T | undefined,
  b: T | undefined,
): -1 | 0 | 1 | undefined {
  if (a === undefined || b === undefined) return undefined
  return a < b ? -1 : a > b ? 1 : 0
}

/** `undefined` for a value the enum got since. */
function positionIn(labels: readonly string[] | undefined, label: string): number | undefined {
  const position = labels?.indexOf(label)
  return position === -1 ? undefined : position
}

function compareCodePoints(a: string, b: string): -1 | 1 {
  // `C` sorts by bytes of UTF-8, which is code point order (JavaScript's `<` compares UTF-16 code units).
  const x = [...a]
  const y = [...b]
  for (const [i, char] of x.entries()) {
    const other = y[i]
    if (other === undefined) break
    const d = codePoint(char) - codePoint(other)
    if (d !== 0) return d < 0 ? -1 : 1
  }
  return x.length < y.length ? -1 : 1
}

/** The code point of one character, as spreading a string gives them. */
function codePoint(char: string): number {
  const point = char.codePointAt(0)
  assert(point !== undefined)
  return point
}

function parseBoolean(text: string): number | undefined {
  const t = text.trim().toLowerCase()
  if (['t', 'true', 'y', 'yes', 'on', '1'].includes(t)) return 1
  if (['f', 'false', 'n', 'no', 'off', '0'].includes(t)) return 0
  return undefined
}

const DECIMAL = /^\s*([+-]?)0*(\d*)(?:\.(\d*?)0*)?\s*$/

function numberKey(text: string): string | undefined {
  const m = DECIMAL.exec(text)
  if (m) return isZero(m) ? '0' : `${m[1] === '-' ? '-' : ''}${m[2] || '0'}${m[3] ? `.${m[3]}` : ''}`
  const n = finiteNumber(text)
  if (n === undefined) return undefined
  // Every digit of a whole number, as a type of exact numbers writes it.
  return Number.isInteger(n) ? String(BigInt(n)) : String(n)
}

function compareNumbers(a: string, b: string): -1 | 0 | 1 | undefined {
  const x = DECIMAL.exec(a)
  const y = DECIMAL.exec(b)
  if (!x || !y) {
    // A JavaScript number rounds an integer past 2^53: SQLite's exact INTEGER against a REAL written with an exponent.
    if (isUnsafeInteger(x) || isUnsafeInteger(y)) return undefined
    return compareOrdered(finiteNumber(a), finiteNumber(b))
  }
  const signX = isZero(x) ? 0 : x[1] === '-' ? -1 : 1
  const signY = isZero(y) ? 0 : y[1] === '-' ? -1 : 1
  if (signX !== signY) return signX < signY ? -1 : 1
  if (signX === 0) return 0
  // Every `DECIMAL` match has an integer part.
  const [, , integerX, fractionX = ''] = x
  const [, , integerY, fractionY = ''] = y
  assert(integerX !== undefined)
  assert(integerY !== undefined)
  const magnitude = compareMagnitudes(integerX, fractionX, integerY, fractionY)
  return (magnitude * signX) as -1 | 0 | 1
}

function isUnsafeInteger(match: RegExpExecArray | null): boolean {
  return match !== null && !Number.isSafeInteger(Number(match[2]))
}

function isZero(match: RegExpExecArray): boolean {
  return match[2] === '' && (match[3] ?? '') === ''
}

function compareMagnitudes(intX: string, fracX: string, intY: string, fracY: string): -1 | 0 | 1 {
  if (intX.length !== intY.length) return intX.length < intY.length ? -1 : 1
  if (intX !== intY) return intX < intY ? -1 : 1
  const width = Math.max(fracX.length, fracY.length)
  const fx = fracX.padEnd(width, '0')
  const fy = fracY.padEnd(width, '0')
  return fx < fy ? -1 : fx > fy ? 1 : 0
}

function finiteNumber(text: string): number | undefined {
  const n = Number(text)
  return Number.isFinite(n) ? n : undefined
}

// `2026-11-10 08:00:00.5+01`, `2026-11-10T07:00:00.500Z`, `2026-11-10`
const DATE_TIME =
  /^(\d{4,})-(\d\d)-(\d\d)(?:[ T](\d\d):(\d\d)(?::(\d\d)(?:\.(\d{1,6}))?)?)?\s*(Z|[+-]\d\d(?::\d\d){0,2})?$/i

/** A date, a `timestamp` or a `timestamptz` as microseconds since the epoch; `undefined` for another type. Postgres
 *  ignores a zone written into a `timestamp` (without time zone) value, which JavaScript can't tell apart. */
function dateTimeOf(text: string, type: string): bigint | undefined {
  if (!DATE_TIME_TYPES.has(type)) return undefined
  return microseconds(text, type === 'timestamptz', type === 'date')
}

/** The UTC time of a date and time, the year as written (`Date.UTC()` reads 0 to 99 as 1900 to 1999); `undefined`
 *  beyond the dates JavaScript holds. */
function utcMilliseconds({ year, month, day, hour, minute, second }: DateTime) {
  const date = new Date(0)
  date.setUTCFullYear(Number(year), Number(month) - 1, Number(day))
  date.setUTCHours(Number(hour), Number(minute), Number(second))
  const time = date.getTime()
  return Number.isNaN(time) ? undefined : time
}

/** A zone that is UTC: `Z`, `+00`, `-00:00`, … */
const UTC_ZONE = /^(Z|[+-]00(:00)*)$/i

function microseconds(text: string, withZone: boolean, dateOnly: boolean): bigint | undefined {
  const m = DATE_TIME.exec(text.trim())
  if (!m) return undefined
  // The year, month and day always match.
  const [, year = '', month = '', day = '', hour = '0', minute = '0', second = '0', fraction = '', zone] = m
  const utc = utcMilliseconds({ year, month, day, hour, minute, second })
  if (utc === undefined) return undefined
  if (dateOnly) return BigInt(utc)
  // A value without a zone is read in the session's time zone, which isn't known here.
  if (withZone && zone === undefined) return undefined
  if (!withZone && zone !== undefined && !UTC_ZONE.test(zone)) return undefined
  const micros = BigInt(utc) * BigInt(1000) + BigInt(fraction.padEnd(6, '0'))
  if (!withZone || zone === undefined || zone.toUpperCase() === 'Z') return micros
  const [h = '0', mm = '0', ss = '0'] = zone.slice(1).split(':')
  const offset = BigInt((Number(h) * 3600 + Number(mm) * 60 + Number(ss)) * 1_000_000)
  return zone.startsWith('-') ? micros + offset : micros - offset
}
