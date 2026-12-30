export { parseSqlite, splitSqlite }
export type { Ast, Span, Parsed }

import { initSync, parse_sql } from '#sqlparser'
import { getWasm } from '#sqlparser-wasm'
import { assert } from '../../util/assert.js'
import { processWide } from '../../util/processWide.js'
import { tokensOf } from './tokens.js'

/** A node of sqlparser-rs's SQLite tree, as `@guanmingchiu/sqlparser-ts` gives it (serde's JSON of the Rust AST). */
type Ast = Record<string, any>
/** Where a node starts and ends: lines and columns from 1, columns counting characters. */
type Span = { start: { line: number; column: number }; end: { line: number; column: number } }

type Parser = { parse_sql(dialect: string, sql: string): Ast[] }

/** A text's statements, and the offset in the text where a node of theirs starts. */
type Parsed = { statements: Ast[]; offsetOf: (start: Span['start']) => number }

/** What the parser reads in place of a piece of the text. */
type Edit = { start: number; end: number; text: string }

// SQLite drivers plan a statement synchronously, before it runs.
function loadParser(): Parser {
  initSync({ module: getWasm() })
  return { parse_sql }
}

/** `text` as the parser reads it, or `null` when it can't. */
function parseSqlite(text: string): Parsed | null {
  const parser = processWide(`sqlparser ${import.meta.url}`, loadParser)
  const statements = parseWith(parser, text)
  if (statements) return { statements, offsetOf: (start) => offsetIn(text, start) }
  const edits = editsOf(text)
  if (edits.length === 0) return null
  const edited = editedBy(edits, text)
  const read = parseWith(parser, edited)
  return read && { statements: read, offsetOf: (start) => offsetBefore(edits, offsetIn(edited, start)) }
}

/** The statements of `text`, each its own text, or `undefined` when the parser can't read it. A `;` ends one where the
 *  text before it reads as one statement alone: a trigger's body holds `;` of its own. */
function splitSqlite(text: string): string[] | undefined {
  const count = parseSqlite(text)?.statements.length
  if (!count) return undefined
  const statements: string[] = []
  let start = 0
  for (const token of tokensOf(text)) {
    if (token.text !== ';' || parseSqlite(text.slice(start, token.start))?.statements.length !== 1) continue
    statements.push(text.slice(start, token.start))
    start = token.end
  }
  if (tokensOf(text.slice(start)).length > 0) statements.push(text.slice(start))
  if (statements.length !== count) return undefined
  return statements
}

function parseWith(parser: Parser, text: string): Ast[] | null {
  try {
    return parser.parse_sql('sqlite', text)
  } catch {
    return null
  }
}

// ── SQL of SQLite's that sqlparser-rs doesn't read ──

/** Words (`*`: any token), how the parser reads what they mean to the matcher, and the words after them that make them
 *  mean something else. A window's frame and an index hint change nothing the matcher tells. SQLite has no `RLIKE`. */
const SPELLINGS: { words: string[]; as: string; unlessNext?: string[] }[] = [
  { words: ['is', 'not'], as: 'IS DISTINCT FROM', unlessNext: ['null', 'true', 'false', 'distinct'] },
  { words: ['is'], as: 'IS NOT DISTINCT FROM', unlessNext: ['null', 'true', 'false', 'distinct', 'not'] },
  { words: ['isnull'], as: 'IS NULL' },
  { words: ['not', 'glob'], as: 'NOT RLIKE' },
  { words: ['not', 'regexp'], as: 'REGEXP' },
  { words: ['not', 'match'], as: 'MATCH' },
  { words: ['as', 'materialized'], as: 'AS' },
  { words: ['as', 'not', 'materialized'], as: 'AS' },
  { words: ['not', 'indexed'], as: ' ' },
  { words: ['indexed', 'by', '*'], as: ' ' },
  { words: ['exclude', 'no', 'others'], as: ' ' },
  { words: ['exclude', 'current', 'row'], as: ' ' },
  { words: ['exclude', 'group'], as: ' ' },
  { words: ['exclude', 'ties'], as: ' ' },
]

// TODO: remove what the parser reads once https://github.com/apache/datafusion-sqlparser-rs/issues/3174 is released.
/** The edits that make the parser read `text`: `SPELLINGS`, and the table unqualified in an upsert's conflict target.
 *  sqlparser-rs takes bare names only there, while Drizzle writes `ON CONFLICT ("todos"."id")`, which SQLite reads as
 *  the column `id` of the table inserted into, the only table in scope. */
function editsOf(text: string): Edit[] {
  const tokens = tokensOf(text)
  const edits: Edit[] = []
  // The parentheses open, a conflict target's own and those in it: `0` outside one.
  let depth = 0
  for (const [i, token] of tokens.entries()) {
    const previous = tokens[i - 1]
    if (depth > 0) {
      if (token.text === '(') depth++
      if (token.text === ')') depth--
      if (token.text !== '.') continue
      assert(previous)
      edits.push({ start: previous.start, end: token.end, text: ' ' })
      continue
    }
    if (token.text === '(' && previous?.word === 'conflict' && tokens[i - 2]?.word === 'on') depth = 1
    // Part of the edit before.
    if (token.start < (edits.at(-1)?.end ?? 0)) continue
    const wordAt = (at: number) => tokens[at]?.word ?? ''
    const spelling = SPELLINGS.find(
      ({ words, unlessNext }) =>
        words.every((word, w) => word === '*' || word === wordAt(i + w)) &&
        !unlessNext?.includes(wordAt(i + words.length)),
    )
    const last = spelling && tokens[i + spelling.words.length - 1]
    if (last) edits.push({ start: token.start, end: last.end, text: spelling.as })
  }
  return edits
}

function editedBy(edits: Edit[], text: string): string {
  let edited = ''
  let copied = 0
  for (const edit of edits) {
    edited += text.slice(copied, edit.start) + edit.text
    copied = edit.end
  }
  return edited + text.slice(copied)
}

/** The offset in a text of what `edits` moved to `offset`. */
function offsetBefore(edits: Edit[], offset: number): number {
  let before = offset
  for (const { start, end, text } of edits) if (start < before) before += end - start - text.length
  return before
}

/** The offset in `text` of a line and column. */
function offsetIn(text: string, { line, column }: Span['start']): number {
  let at = 0
  for (let l = 1; l < line; l++) at = text.indexOf('\n', at) + 1
  for (let c = 1; c < column; c++) {
    const code = text.codePointAt(at)
    at++
    // Two UTF-16 units.
    if (code !== undefined && code > 0xffff) at++
  }
  return at
}
