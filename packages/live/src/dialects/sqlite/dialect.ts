export { SQLITE, numberParams, paramValues, tokensOf }

import { fromClauseIn, parenthesizedIn, topLevelFromIn, type Dialect } from '../../core/dialect.js'
import { assert } from '../../util/assert.js'
import { SQLITE_FUNCTIONS, sqliteCollate } from './functions.js'

/**
 * SQLite's SQL. Offsets are JavaScript string offsets into the text with its parameters numbered (`numberParams()`),
 * which is the text the planner parses. A query of ours names a parameter `?NNN`, and is sent with every parameter
 * anonymous (`?`), its values in the order they appear: drivers bind an array of values to `?` in that order only.
 */
const SQLITE: Dialect = {
  topLevelFrom: (text) => topLevelFromIn(tokensOf(text)),
  fromClauseAt(text, location) {
    const clause = fromClauseIn(tokensOf(text), location, AFTER_WHERE)
    return clause && { start: clause.start, text: text.slice(clause.start, clause.end).trim() }
  },
  parenthesizedAt(text, location) {
    const span = parenthesizedIn(tokensOf(text), location)
    return span && text.slice(span.start, span.end)
  },
  statementEnd(text) {
    const last = tokensOf(text)
      .filter((t) => t.text !== ';')
      .at(-1)
    assert(last)
    return last.end
  },
  insertAt(text, at, insert) {
    return text.slice(0, at) + insert + text.slice(at)
  },
  bindParams(text) {
    const params: number[] = []
    let bound = ''
    let copied = 0
    for (const token of tokensOf(text)) {
      if (!token.param) continue
      params.push(Number(token.text.slice(1)) - 1)
      bound += `${text.slice(copied, token.start)}?`
      copied = token.end
    }
    return { text: bound + text.slice(copied), params }
  },
  param: (number) => `?${number}`,
  likeEscape: undefined,
  // `PRAGMA case_sensitive_like`, set on one connection.
  likeVariesByConnection: true,
  functions: SQLITE_FUNCTIONS,
  collate: sqliteCollate,
  // A value SQLite stores as another class than its column's affinity gives (a BLOB in a `TEXT` column, text that isn't
  // a number in an `INTEGER` one) compares with the column's other values by its class first: it comes as `0`.
  text: (expression, column) => {
    if (column?.sqlType === 'blob') return blobText(expression)
    const classes = column && STORAGE_CLASSES[column.sqlType]
    if (!classes) return castText(expression)
    const text = NUMBER_TYPES.has(column.sqlType) ? numberText(expression) : `CAST(${expression} AS TEXT)`
    return `CASE WHEN typeof(${expression}) IN ('null', ${classes}) THEN ${text} ELSE 0 END`
  },
  jsonArray: (expressions) => `json_array(${expressions.join(', ')})`,
  jsonAgg: (expression) => `coalesce(json_group_array(${expression}), '[]')`,
  // SQLite converts an operand to the affinity of the column it's compared with as it compares: the value it ends up
  // with has the text form the column's values get (a REAL bound to a TEXT column compares as `'10.0'`).
  operand: (expression, _node, { as, form }) => {
    if (form === 'list') return undefined
    if (form === 'nullness') return `CASE WHEN (${expression}) IS NULL THEN NULL ELSE '' END`
    // `LIKE` ignores ASCII case, unless the connection turned `PRAGMA case_sensitive_like` on, which can't be read, or
    // loaded the ICU extension, whose `LIKE` ignores every letter's: there, the pattern comes as `0`, which the matcher
    // takes as unknown.
    if (form === 'pattern')
      return `CASE WHEN 'a' LIKE 'A' AND 'é' NOT LIKE 'É' THEN ${castText(`(${expression})`)} ELSE 0 END`
    // A computed value has no affinity: SQLite compares it with an operand of another class by class (every number sorts
    // before every text), not by value. Such an operand comes as `0`, which the matcher takes as unknown.
    if (form === 'computed') {
      if (as?.category === 'S')
        return `CASE WHEN typeof(${expression}) IN ('null', 'text') THEN ${expression} ELSE 0 END`
      if (as?.category !== 'N') return undefined
      return `CASE WHEN typeof(${expression}) IN ('null', 'integer', 'real') THEN ${numberText(`(${expression})`)} ELSE 0 END`
    }
    if (as?.sqlType === 'blob') return blobText(`(${expression})`)
    if (!as || !NUMBER_TYPES.has(as.sqlType)) return castText(`(${expression})`)
    // A number column converts only text that is a number (not `''`, nor `'0x1'`): `CAST(… AS NUMERIC)` compares with
    // the operand as the column does. Text it leaves as text equals no number: it comes as `0`, which the matcher takes
    // as unknown.
    const number = `CAST((${expression}) AS NUMERIC)`
    return `CASE WHEN (${expression}) IS NULL THEN NULL WHEN (${expression}) = ${number} THEN ${numberText(number)} ELSE 0 END`
  },
}

/** The types of the columns with a number affinity. */
const NUMBER_TYPES = new Set(['integer', 'real', 'numeric'])

/**
 * The text of a number that tells every REAL apart: `CAST(… AS TEXT)` rounds a REAL to 15 digits on older SQLite
 * (libSQL, D1), so `0.1 + 0.2` and `0.3` both come as `'0.3'`. A REAL its 17 digits don't give back (`Inf`) comes as
 * `0`, which the matcher takes as unknown.
 */
function numberText(expression: string): string {
  const digits = `printf('%!.17g', ${expression})`
  return `CASE typeof(${expression}) WHEN 'real' THEN CASE WHEN CAST(${digits} AS REAL) = ${expression} THEN ${digits} ELSE 0 END ELSE CAST(${expression} AS TEXT) END`
}

/** The text of a value of a column without affinity: a BLOB's bytes in hex, since its bytes may not be text, and
 *  equal bytes are equal BLOBs. A value of another class comes as `0`, which the matcher takes as unknown. */
function blobText(expression: string): string {
  return `CASE typeof(${expression}) WHEN 'null' THEN NULL WHEN 'blob' THEN hex(${expression}) ELSE 0 END`
}

/** `CAST(… AS TEXT)`, which decodes a BLOB's bytes as text: two BLOBs can come as the same text, or as text that isn't
 *  UTF-8, which libSQL can't read. A BLOB comes as `0`, which the matcher takes as unknown. */
function castText(expression: string): string {
  return `CASE WHEN typeof(${expression}) = 'blob' THEN 0 ELSE CAST(${expression} AS TEXT) END`
}

/** The storage classes of the values a column's affinity gives; `blob` gives any. */
const STORAGE_CLASSES: Record<string, string> = {
  text: `'text'`,
  integer: `'integer', 'real'`,
  real: `'integer', 'real'`,
  numeric: `'integer', 'real'`,
}

/** Keywords ending a `FROM … WHERE …` at its own depth. */
const AFTER_WHERE = new Set([
  'group',
  'having',
  'window',
  'order',
  'limit',
  'union',
  'intersect',
  'except',
  'returning',
])

/** `text` with each parameter written `?NNN`, by its number (`paramsOf()`). */
function numberParams(text: string): string {
  let numbered = ''
  let copied = 0
  for (const { token, number } of paramsOf(text)) {
    numbered += `${text.slice(copied, token.start)}?${number}`
    copied = token.end
  }
  return numbered + text.slice(copied)
}

/**
 * The values of `text`'s parameters by number, as SQLite binds the app's: a named one by its name, with or without
 * its prefix, each other number the next of `anonymous`. `undefined` when `named` lacks a name.
 */
function paramValues(
  text: string,
  anonymous: readonly unknown[],
  named: Record<string, unknown>,
): unknown[] | undefined {
  const names: (string | undefined)[] = []
  for (const { token, number } of paramsOf(text)) {
    names.length = Math.max(names.length, number)
    if (!token.text.startsWith('?')) names[number - 1] = token.text
  }
  const values: unknown[] = []
  let next = 0
  for (const name of names) {
    if (name === undefined) {
      values.push(anonymous[next++])
      continue
    }
    const key = [name, name.slice(1)].find((key) => Object.hasOwn(named, key))
    if (key === undefined) return undefined
    values.push(named[key])
  }
  return values
}

/** `text`'s parameters, each with the number SQLite gives it: `?` one more than the largest number before it, `?NNN`
 *  its own, `:name`, `@name` and `$name` the same number at each use. */
function* paramsOf(text: string): Generator<{ token: Token; number: number }> {
  let largest = 0
  const names = new Map<string, number>()
  for (const token of tokensOf(text)) {
    if (!token.param) continue
    let number: number
    if (token.text === '?') number = largest + 1
    else if (token.text.startsWith('?')) number = Number(token.text.slice(1))
    else {
      number = names.get(token.text) ?? largest + 1
      names.set(token.text, number)
    }
    largest = Math.max(largest, number)
    yield { token, number }
  }
}

type Token = { text: string; start: number; end: number; word?: string; param?: true }

// Comments and whitespace (skipped), quoted strings and names, blobs, parameters, numbers, words, any other character.
const TOKEN =
  /\s+|--[^\n]*|\/\*[\s\S]*?(?:\*\/|$)|'(?:[^']|'')*'?|"(?:[^"]|"")*"?|`(?:[^`]|``)*`?|\[[^\]]*\]?|[xX]'[^']*'?|\?\d*|[:@$][\p{L}\p{N}_$]+|\d[\d.]*(?:[eE][+-]?\d+)?|\.\d+(?:[eE][+-]?\d+)?|[\p{L}_][\p{L}\p{N}_$]*|[\s\S]/uy

const WHITESPACE = /\s/
const PARAM_PREFIX = /[:@$]/
const WORD_START = /[\p{L}_]/u
const BLOB_START = /^[xX]'/

/** The tokens of `text`, as SQLite's tokenizer splits it, without comments and whitespace. */
function tokensOf(text: string): Token[] {
  const tokens: Token[] = []
  TOKEN.lastIndex = 0
  for (let match = TOKEN.exec(text); match; match = TOKEN.exec(text)) {
    const [token] = match
    const start = match.index
    const first = token.charAt(0)
    if (WHITESPACE.test(first) || token.startsWith('--') || token.startsWith('/*')) continue
    const end = start + token.length
    if (first === '?' || (PARAM_PREFIX.test(first) && token.length > 1))
      tokens.push({ text: token, start, end, param: true })
    else if (WORD_START.test(first) && !BLOB_START.test(token))
      tokens.push({ text: token, start, end, word: token.toLowerCase() })
    else tokens.push({ text: token, start, end })
  }
  return tokens
}
