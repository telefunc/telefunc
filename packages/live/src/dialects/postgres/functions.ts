export { POSTGRES_FUNCTIONS, postgresConstants, postgresCollate }

import type { Collation } from '../../core/collation.js'
import { ofTexts, scalarFunctions, typeOfText, type Constants, type ScalarFunction } from '../../core/functions.js'
import { contains, hasKey, isScalar, JsonNumber, memberOf, parseJson, printJson, type Json } from '../../core/json.js'
import { isInteger, isJson, isText, type HiddenValue, type ValueType } from '../../core/types.js'
import { hasAll, hasAny, itemsOf, ofArrays } from './arrays.js'

const NO_COLLATION: Collation = { source: 'default', orderable: false, deterministic: true }

/** A type of Postgres's own, by its name. */
function builtIn(type: string, category: string): ValueType {
  const base = ['pg_catalog', type] as const
  return { category, type, sqlType: base.join('.'), base, collation: NO_COLLATION }
}

const INT4 = builtIn('int4', 'N')
const BOOL = builtIn('bool', 'B')
const DATE = builtIn('date', 'D')
const JSONB = builtIn('jsonb', 'U')

/** `Catalog.constants`, given the database's own collation. */
function postgresConstants(collation: Collation): Constants {
  return { text: { ...builtIn('text', 'S'), collation }, integer: INT4, boolean: BOOL }
}

/** The collations that order text by its code points. */
const CODE_POINT_COLLATIONS = new Set(['C', 'POSIX', 'ucs_basic'])

/** `Dialect.collate()` on Postgres. */
function postgresCollate(name: string): Collation | undefined {
  if (!CODE_POINT_COLLATIONS.has(name)) return undefined
  return { source: 'explicit', orderable: true, deterministic: true, casing: 'ascii' }
}

const INTEGER = /^\s*[+-]?\d+\s*$/

/** `->` or `->>`: what `print` gives of the member of a `json` or `jsonb` value a key names, or an index. */
function jsonMember(returns: 'json' | 'text', print: (json: Json) => HiddenValue): ScalarFunction {
  return ([json, key], constants) => {
    const keyType = keyTypeOf(key, constants)
    if (!json || !isJson(json) || !keyType) return undefined
    const isJsonb = json.base[1] === 'jsonb'
    const memberAt = (holder: Json, at: string) => {
      if (keyType !== INT4) return memberOf(holder, at)
      // A `jsonb` that is no object and no array is stored as an array of one.
      if (isJsonb && isScalar(holder)) return memberOf([holder], Number(at))
      return memberOf(holder, Number(at))
    }
    let type = json
    if (returns === 'text') type = textFrom(key, constants)
    return {
      takes: [json, keyType],
      returns: type,
      of: (value, at) => {
        const parsed = parseJson(value)
        if (parsed === undefined) return undefined
        const member = memberAt(parsed, at)
        if (member === undefined) return null
        return print(member)
      },
    }
  }
}

/** What a key of the type `key` is read as: an index, or a text, as one without a type is. */
function keyTypeOf(key: ValueType | undefined, { text }: Constants): ValueType | undefined {
  if (!key || isText(key)) return text
  if (isInteger(key)) return INT4
  return undefined
}

/** The type of a text computed from a value of `type`, whose collation it has when that is a text too. */
function textFrom(type: ValueType | undefined, constants: Constants): ValueType {
  if (type && isText(type)) return typeOfText([type], constants)
  return typeOfText([], constants)
}

/** A JSON value as text: `undefined` for an object or an array, which Postgres prints its own way. */
function textOfJson(json: Json): HiddenValue {
  if (json instanceof JsonNumber) return json.text
  if (typeof json === 'boolean') return String(json)
  if (json === null || typeof json === 'string') return json
  return undefined
}

/** `@>`, of `jsonb` values or of arrays. */
const containing: ScalarFunction = (types, constants) => {
  if (!types.some((type) => type?.type === 'jsonb')) return ofArrays(hasAll)(types, constants)
  return {
    takes: [JSONB, JSONB],
    returns: constants.boolean,
    of: (a, b) => {
      const [value, part] = [parseJson(a), parseJson(b)]
      if (value === undefined || part === undefined) return undefined
      return String(contains(value, part))
    },
  }
}

/** `a operator b` as `b other a`. */
function swapped(other: ScalarFunction): ScalarFunction {
  return ([a, b], constants) => {
    const computation = other([b, a], constants)
    return computation && { ...computation, of: (a, b, c) => computation.of(b, a, c) }
  }
}

/** `replace()`, which finds an empty text nowhere. */
function replace(text: string, from: string, to: string): string {
  if (from === '') return text
  return text.replaceAll(from, () => to)
}

/** `text::int4`; `undefined` when it fails. */
function integerOf(text: string): string | undefined {
  const number = Number(text)
  if (!INTEGER.test(text) || number < -(2 ** 31) || number >= 2 ** 31) return undefined
  return String(number)
}

/** What the matcher computes of Postgres's functions, operators and casts (`::type`). */
const POSTGRES_FUNCTIONS = scalarFunctions({
  btrim: ofTexts(1, 'text', () => (text) => text.replace(/^ +| +$/g, '')),
  replace: ofTexts(3, 'text', () => replace),
  '->': jsonMember('json', printJson),
  '->>': jsonMember('text', textOfJson),
  '@>': containing,
  '<@': swapped(containing),
  '&&': ofArrays(hasAny),
  cardinality: ([array], { integer }) =>
    array?.element && { takes: [array], returns: integer, of: (items) => String(itemsOf(items).length) },
  '?': ([json], { text, boolean }) => {
    if (json?.type !== 'jsonb') return undefined
    return {
      takes: [JSONB, text],
      returns: boolean,
      of: (value, key) => {
        const parsed = parseJson(value)
        if (parsed === undefined) return undefined
        return String(hasKey(parsed, key))
      },
    }
  },
  // Types whose text form is their text.
  '::text': ([from], constants) => {
    if (!from || !(isText(from) || isInteger(from) || from.category === 'E' || from.type === 'uuid')) return undefined
    return { takes: [from], returns: textFrom(from, constants), of: (value) => value }
  },
  '::int4': ofTexts(1, 'integer', () => integerOf),
  // Not of a `timestamptz`: its day depends on the session's time zone.
  '::date': ([from]) => {
    if (from?.type !== 'timestamp') return undefined
    return { takes: [from], returns: DATE, of: (value) => /^\d{4}-\d\d-\d\d(?= )/.exec(value)?.[0] }
  },
})
