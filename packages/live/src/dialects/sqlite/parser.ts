export { parseSqlite, splitSqlite, offsetOf }
export type { Ast, Span }

import { loadParser } from '#sqlparser'
import { assert } from '../../util/assert.js'
import { processWide } from '../../util/processWide.js'
import { tokensOf } from './dialect.js'

/** A node of sqlparser-rs's SQLite tree, as `@guanmingchiu/sqlparser-ts` gives it (serde's JSON of the Rust AST). */
type Ast = Record<string, any>
/** Where a node starts and ends: lines and columns from 1, columns counting characters. */
type Span = { start: { line: number; column: number }; end: { line: number; column: number } }

type Parser = { parse_sql(dialect: string, sql: string): Ast[] }

/** The statements of `text`, or `null` when the parser can't read it. */
function parseSqlite(text: string): Ast[] | null {
  const parser = processWide(`sqlparser ${import.meta.url}`, loadParser)
  const statements = parseWith(parser, text)
  if (statements) return statements
  const bare = bareConflictTargets(text)
  return bare === null ? null : parseWith(parser, bare)
}

/** The statements of `text`, each its own text, or `undefined` when the parser can't read it. A `;` ends one where the
 *  text before it reads as one statement alone: a trigger's body holds `;` of its own. */
function splitSqlite(text: string): string[] | undefined {
  const count = parseSqlite(text)?.length
  if (!count) return undefined
  const statements: string[] = []
  let start = 0
  for (const token of tokensOf(text)) {
    if (token.text !== ';' || parseSqlite(text.slice(start, token.start))?.length !== 1) continue
    statements.push(text.slice(start, token.start))
    start = token.end
  }
  if (tokensOf(text.slice(start)).length > 0) statements.push(text.slice(start))
  return statements.length === count ? statements : undefined
}

function parseWith(parser: Parser, text: string): Ast[] | null {
  try {
    return parser.parse_sql('sqlite', text)
  } catch {
    return null
  }
}

// TODO: remove once https://github.com/apache/datafusion-sqlparser-rs/issues/3174 is released.
/**
 * `text` with the columns of each upsert's conflict target unqualified, at the same offsets, or `null` when it has
 * none to unqualify. sqlparser-rs takes bare names only there, while Drizzle writes `ON CONFLICT ("todos"."id")`,
 * which SQLite reads as the column `id` of the table inserted into, the only table in scope.
 */
function bareConflictTargets(text: string): string | null {
  const tokens = tokensOf(text)
  let bare = text
  // The parentheses open, a conflict target's own and those in it: `0` outside one.
  let depth = 0
  for (const [i, { text: token, end }] of tokens.entries()) {
    const previous = tokens[i - 1]
    if (depth === 0) {
      if (token === '(' && previous?.word === 'conflict' && tokens[i - 2]?.word === 'on') depth = 1
      continue
    }
    if (token === '(') depth++
    if (token === ')') depth--
    if (token !== '.') continue
    assert(previous)
    bare = bare.slice(0, previous.start) + ' '.repeat(end - previous.start) + bare.slice(end)
  }
  return bare === text ? null : bare
}

/** The offset in `text` of a span's line and column. */
function offsetOf(text: string, { line, column }: Span['start']): number {
  let at = 0
  for (let l = 1; l < line; l++) at = text.indexOf('\n', at) + 1
  for (let c = 1; c < column; c++) {
    const code = text.codePointAt(at)
    at += code !== undefined && code > 0xffff ? 2 : 1
  }
  return at
}
