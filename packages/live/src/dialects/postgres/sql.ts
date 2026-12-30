export {
  loadParser,
  parseStatements,
  splitPostgres,
  topLevelFrom,
  fromClauseAt,
  parenthesizedAt,
  statementEnd,
  spliceBytes,
  characterAt,
  renumberParams,
}

import { getWasm } from '#libpg-query-wasm'
import { loadModule, parseSync, scanSync } from '#libpg-query'
import { fromClauseIn, parenthesizedIn, topLevelFromIn, type StatementToken } from '../../core/dialect.js'
import type { Node } from '../../core/tree.js'
import { assert } from '../../util/assert.js'
import { processWide } from '../../util/processWide.js'

const ENCODER = new TextEncoder()
const DECODER = new TextDecoder()

function loadParser(): Promise<void> {
  return processWide(`libpg-query ${import.meta.url}`, () => loadModule({ wasm: getWasm() }))
}

/** The statements of `text`, or `null` when Postgres's own parser rejects it (the database will report why). */
function parseStatements(text: string): Node[] | null {
  // The parser refuses it, but Postgres runs it: Prisma checks an idle connection with it.
  if (text === '') return []
  try {
    return parseSync(text).stmts?.map((s) => s.stmt as Node) ?? []
  } catch {
    return null
  }
}

// ── Text (the scanner's offsets are UTF-8 byte offsets) ──

/** Keywords ending a `FROM … WHERE …` at its own depth. */
const AFTER_WHERE = new Set([
  'group',
  'having',
  'window',
  'order',
  'limit',
  'offset',
  'fetch',
  'for',
  'union',
  'intersect',
  'except',
])

/** Byte offset of the `FROM` keyword of the outermost `SELECT`. */
function topLevelFrom(text: string): number | undefined {
  return topLevelFromIn(tokensOf(text))
}

/** The `FROM` naming a table at byte `location`, up to the end of its `WHERE`: the byte offset of the keyword, and
 *  the text. */
function fromClauseAt(text: string, location: number): { start: number; text: string } | undefined {
  const clause = fromClauseIn(tokensOf(text), location, AFTER_WHERE)
  if (!clause) return undefined
  const { start, end } = clause
  return { start, text: DECODER.decode(ENCODER.encode(text).subarray(start, end)).trim() }
}

/** The text from the first `(` at or after byte `location` to its matching `)`. */
function parenthesizedAt(text: string, location: number): string | undefined {
  const span = parenthesizedIn(tokensOf(text), location)
  return span && DECODER.decode(ENCODER.encode(text).subarray(span.start, span.end))
}

/** Byte offset just after the statement's last token (before a trailing `;` or comment). */
function statementEnd(text: string): number {
  const tokens = scanSync(text).tokens.filter((t) => t.text !== ';' && !t.tokenName.includes('COMMENT'))
  const last = tokens.at(-1)
  assert(last)
  return last.end
}

/** The statements of `text`, each its own text; `undefined` when Postgres's parser rejects it. */
function splitPostgres(text: string): string[] | undefined {
  let statements
  try {
    statements = parseSync(text).stmts ?? []
  } catch {
    return undefined
  }
  const bytes = ENCODER.encode(text)
  return statements.map(({ stmt_location: at = 0, stmt_len: length }) => {
    // A statement's length is 0 when it runs to the end of the text.
    if (!length) return DECODER.decode(bytes.subarray(at)).trim()
    return DECODER.decode(bytes.subarray(at, at + length)).trim()
  })
}

function spliceBytes(text: string, at: number, insert: string): string {
  const bytes = ENCODER.encode(text)
  return DECODER.decode(bytes.subarray(0, at)) + insert + DECODER.decode(bytes.subarray(at))
}

/** The offset in characters of the byte `at`. */
function characterAt(text: string, at: number): number {
  return DECODER.decode(ENCODER.encode(text).subarray(0, at)).length
}

/** `text` with its parameters renumbered `$1`, `$2`, … in order of first use, and the index each had before. */
function renumberParams(text: string): { text: string; params: number[] } {
  const bytes = ENCODER.encode(text)
  const params: number[] = []
  let renumbered = ''
  let copied = 0
  for (const token of scanSync(text).tokens) {
    if (token.tokenName !== 'PARAM') continue
    const index = Number(token.text.slice(1)) - 1
    if (!params.includes(index)) params.push(index)
    renumbered += `${DECODER.decode(bytes.subarray(copied, token.start))}$${params.indexOf(index) + 1}`
    copied = token.end
  }
  return { text: renumbered + DECODER.decode(bytes.subarray(copied)), params }
}

/** The scanner's tokens, with a `word` for a keyword only. */
function tokensOf(text: string): StatementToken[] {
  return scanSync(text).tokens.map(({ text, start, end, keywordKind }) => {
    if (keywordKind === 0) return { text, start, end }
    return { text, start, end, word: text.toLowerCase() }
  })
}
