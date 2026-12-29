export { SQLITE }

import { fromClauseIn, parenthesizedIn, topLevelFromIn, type Dialect } from '../../core/dialect.js'
import { assert } from '../../util/assert.js'
import { SQLITE_FUNCTIONS, sqliteCollate } from './functions.js'
import { tokensOf } from './tokens.js'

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
  usingTakesFirst: true,
  functions: SQLITE_FUNCTIONS,
  collate: sqliteCollate,
  // A value SQLite stores as another class than its column's affinity gives (a BLOB in a `TEXT` column, text that isn't
  // a number in an `INTEGER` one) compares with the column's other values by its class first: it comes as `0`.
  text: (expression, column) => {
    if (column?.sqlType === 'blob') return blobText(expression)
    // Not `typeof(…) IN (…)`: SQLite makes an index of a list of three on each run.
    const ofClass = `CASE typeof(${expression}) WHEN 'null' THEN NULL`
    const cast = `CAST(${expression} AS TEXT)`
    if (column?.sqlType === 'text') return `${ofClass} WHEN 'text' THEN ${cast} ELSE 0 END`
    if (!column || !NUMBER_TYPES.has(column.sqlType)) return castText(expression)
    return `${ofClass} WHEN 'integer' THEN ${cast} WHEN 'real' THEN ${realText(expression)} ELSE 0 END`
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
      const text = numberText(`(${expression})`)
      return `CASE WHEN typeof(${expression}) IN ('null', 'integer', 'real') THEN ${text} ELSE 0 END`
    }
    if (as?.sqlType === 'blob') return blobText(`(${expression})`)
    if (!as || !NUMBER_TYPES.has(as.sqlType)) return castText(`(${expression})`)
    // A number column converts only text that is a number (not `''`, nor `'0x1'`): `CAST(… AS NUMERIC)` compares with
    // the operand as the column does. Text it leaves as text equals no number: it comes as `0`, which the matcher takes
    // as unknown.
    const number = `CAST((${expression}) AS NUMERIC)`
    const equal = `WHEN (${expression}) = ${number} THEN ${numberText(number)}`
    return `CASE WHEN (${expression}) IS NULL THEN NULL ${equal} ELSE 0 END`
  },
}

/** The types of the columns with a number affinity. */
const NUMBER_TYPES = new Set(['integer', 'real', 'numeric'])

/** The text of a number. */
function numberText(expression: string): string {
  return `CASE typeof(${expression}) WHEN 'real' THEN ${realText(expression)} ELSE CAST(${expression} AS TEXT) END`
}

/**
 * The text of a REAL that tells every REAL apart: `CAST(… AS TEXT)` rounds it to 15 digits on older SQLite (D1), so
 * `0.1 + 0.2` and `0.3` both come as `'0.3'`. A REAL its 17 digits don't give back (`Inf`) comes as `0`, which the
 * matcher takes as unknown.
 */
function realText(expression: string): string {
  const digits = `printf('%!.17g', ${expression})`
  return `CASE WHEN CAST(${digits} AS REAL) = ${expression} THEN ${digits} ELSE 0 END`
}

/** The text of a value of a column without affinity: a BLOB's bytes in hex, since its bytes may not be text, and
 *  equal bytes are equal BLOBs. A value of another class comes as `0`, which the matcher takes as unknown. */
function blobText(expression: string): string {
  return `CASE typeof(${expression}) WHEN 'null' THEN NULL WHEN 'blob' THEN hex(${expression}) ELSE 0 END`
}

/** `CAST(… AS TEXT)`, which decodes a BLOB's bytes as text: two BLOBs can come as the same text, or as text that isn't
 *  UTF-8. A BLOB comes as `0`, which the matcher takes as unknown. */
function castText(expression: string): string {
  return `CASE WHEN typeof(${expression}) = 'blob' THEN 0 ELSE CAST(${expression} AS TEXT) END`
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
