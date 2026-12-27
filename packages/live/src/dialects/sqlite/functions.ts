export { SQLITE_FUNCTIONS, SQLITE_CONSTANTS, sqliteCollate }

import type { Collation } from '../../core/collation.js'
import { ofTexts, scalarFunctions, type Constants, type ScalarFunction } from '../../core/functions.js'
import { memberOf, parseJson, printJson, type Json } from '../../core/json.js'
import { isInteger, isText, type HiddenValue, type ValueType } from '../../core/types.js'

/** SQLite's `BINARY` collation, what texts compare under when neither names one. */
const BINARY: Collation = { source: 'default', orderable: true, deterministic: true, casing: 'ascii' }

/** A value of an affinity. */
function ofAffinity(affinity: string, category: string): ValueType {
  return { category, type: affinity, sqlType: affinity, base: ['main', affinity], collation: BINARY }
}

const INTEGER = ofAffinity('integer', 'N')
const TEXT = ofAffinity('text', 'S')
/** SQLite's booleans are the integers 1 and 0. */
const SQLITE_CONSTANTS: Constants = { text: TEXT, integer: INTEGER, boolean: INTEGER }

/** `Dialect.collate()` on SQLite. */
function sqliteCollate(name: string): Collation | undefined {
  if (name === 'binary') return { ...BINARY, source: 'explicit' }
  return name === 'nocase' ? { ...BINARY, source: 'explicit', foldsAscii: true } : undefined
}

/** A path into a JSON value: `$.a."b c"[0]`. */
const PATH = /^\$(?:\.(?:"[^"]*"|[^."[]+)|\[\d+\])*$/
const STEP = /\.(?:"([^"]*)"|([^."[]+))|\[(\d+)\]/g

function stepsOf(path: string): (string | number)[] | undefined {
  if (!PATH.test(path)) return undefined
  return [...path.matchAll(STEP)].map(([, quoted, bare = '', index]) => {
    if (index !== undefined) return Number(index)
    return quoted ?? bare
  })
}

/** `->`, `->>` or `json_extract()`: what `print` gives of what a path finds in a JSON text; a key or an index is one
 *  too, but for `json_extract()`. */
function jsonMember(print: (json: Json) => HiddenValue, { pathOnly }: { pathOnly: boolean }): ScalarFunction {
  return ([json, at]) => {
    const byIndex = at !== undefined && isInteger(at)
    if (!json || !isText(json) || (at && !byIndex && !isText(at))) return undefined
    return {
      takes: [json, byIndex ? INTEGER : TEXT],
      returns: TEXT,
      of: (value, path) => {
        const isKey = !pathOnly && !path.startsWith('$')
        const steps = isKey ? [byIndex ? Number(path) : path] : stepsOf(path)
        let found = parseJson(value)
        if (found === undefined || !steps) return undefined
        for (const step of steps) if (found !== undefined) found = memberOf(found, step)
        return found === undefined ? null : print(found)
      },
    }
  }
}

/** A JSON string's value. SQLite gives a number or a boolean as a number, which doesn't compare as text. */
function textOfJson(json: Json): HiddenValue {
  return json === null || typeof json === 'string' ? json : undefined
}

/** Whether `text` matches a `GLOB` pattern; `undefined` for one with a set (`[a-z]`). */
function glob(text: string, pattern: string): string | undefined {
  if (pattern.includes('[')) return undefined
  const source = pattern
    .replace(/[.+^${}()|\]\\]/g, '\\$&')
    .replaceAll('*', '[^]*')
    .replaceAll('?', '[^]')
  return new RegExp(`^${source}$`, 'u').test(text) ? '1' : '0'
}

/** What the matcher computes of SQLite's functions and operators. */
const SQLITE_FUNCTIONS = scalarFunctions({
  trim: ofTexts(1, 'text', () => (text) => text.replace(/^ +| +$/g, '')),
  glob: ofTexts(2, 'boolean', () => glob),
  // A column's value without its affinity, for a comparison that ignores its collation or whose values all have `BINARY`.
  'sqlite:value': ([type]) => {
    if (!type || type.collation.foldsAscii) return undefined
    return { takes: [type], returns: isText(type) ? TEXT : type, of: (value) => value }
  },
  '->': jsonMember(printJson, { pathOnly: false }),
  '->>': jsonMember(textOfJson, { pathOnly: false }),
  json_extract: jsonMember(textOfJson, { pathOnly: true }),
})
