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
    const byIndex = key !== undefined && isInteger(key)
    if (!json || !isJson(json) || (key && !byIndex && !isText(key))) return undefined
    const isJsonb = json.base[1] === 'jsonb'
    return {
      takes: [json, byIndex ? INT4 : constants.text],
      returns: returns === 'json' ? json : typeOfText(key && !byIndex ? [key] : [], constants),
      of: (value, at) => {
        const parsed = parseJson(value)
        if (parsed === undefined) return undefined
        // A `jsonb` that is no object and no array is stored as an array of one.
        const holder = byIndex && isJsonb && isScalar(parsed) ? [parsed] : parsed
        const member = memberOf(holder, byIndex ? Number(at) : at)
        return member === undefined ? null : print(member)
      },
    }
  }
}

/** A JSON value as text: `undefined` for an object or an array, which Postgres prints its own way. */
function textOfJson(json: Json): HiddenValue {
  if (json instanceof JsonNumber) return json.text
  if (typeof json === 'boolean') return String(json)
  return json === null || typeof json === 'string' ? json : undefined
}

/** `@>`, of `jsonb` values or of arrays. */
const containing: ScalarFunction = (types, constants) => {
  if (!types.some((type) => type?.type === 'jsonb')) return ofArrays(hasAll)(types, constants)
  return {
    takes: [JSONB, JSONB],
    returns: constants.boolean,
    of: (a, b) => {
      const [value, part] = [parseJson(a), parseJson(b)]
      return value === undefined || part === undefined ? undefined : String(contains(value, part))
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

/** What the matcher computes of Postgres's functions, operators and casts (`::type`). */
const POSTGRES_FUNCTIONS = scalarFunctions({
  btrim: ofTexts(1, 'text', () => (text) => text.replace(/^ +| +$/g, '')),
  replace: ofTexts(3, 'text', () => (text, from, to) => (from === '' ? text : text.replaceAll(from, () => to))),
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
        return parsed === undefined ? undefined : String(hasKey(parsed, key))
      },
    }
  },
  // Types whose text form is their text.
  '::text': ([from], constants) => {
    if (!from || !(isText(from) || isInteger(from) || from.category === 'E' || from.type === 'uuid')) return undefined
    return { takes: [from], returns: typeOfText(isText(from) ? [from] : [], constants), of: (value) => value }
  },
  '::int4': ofTexts(1, 'integer', () => (text) => {
    const number = INTEGER.test(text) ? Number(text) : Number.NaN
    return -(2 ** 31) <= number && number < 2 ** 31 ? String(number) : undefined
  }),
  // Not of a `timestamptz`: its day depends on the session's time zone.
  '::date': ([from]) => {
    if (from?.type !== 'timestamp') return undefined
    return { takes: [from], returns: DATE, of: (value) => /^\d{4}-\d\d-\d\d(?= )/.exec(value)?.[0] }
  },
})
