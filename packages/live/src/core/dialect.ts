export { topLevel, topLevelFromIn, fromClauseIn, parenthesizedIn }
export type { Dialect, Comparison, StatementToken }

import type { Catalog, Column } from './catalog.js'
import type { Collation } from './collation.js'
import type { ScalarFunction } from './functions.js'
import type { Node } from './tree.js'
import type { ValueType } from './types.js'

/**
 * What the matcher needs to know of the database's SQL: where to find the parts of a statement's text, and how to
 * write the queries of its own that run next to it. A parse tree's `location` is an offset into the text in the form
 * this dialect's own functions read. The parts are cut out of the statement's own text, not printed from its tree: a
 * SQLite statement's tree is lowered into Postgres's nodes, which a Postgres deparser can't print back as SQLite.
 */
type Dialect = {
  /** Offset of the `FROM` keyword of the outermost `SELECT`. */
  topLevelFrom(text: string): number | undefined
  /** The `FROM` naming a table at `location`, up to the end of its `WHERE`: the offset of the keyword, and the text. */
  fromClauseAt(text: string, location: number): { start: number; text: string } | undefined
  /** The text from the first `(` at or after `location` to its matching `)`. */
  parenthesizedAt(text: string, location: number): string | undefined
  /** Offset just after the statement's last token (before a trailing `;` or comment). */
  statementEnd(text: string): number
  /** A copy of `text` with `insert` at offset `at`. */
  insertAt(text: string, at: number, insert: string): string
  /** A query of ours as it is sent, and the index of the read's parameter each of its parameters takes. */
  bindParams(text: string): { text: string; params: number[] }
  /** How a query of ours names the read's parameter `number` (1-based): `bindParams()` reads it back. */
  param(number: number): string
  /** The character escaping `%` and `_` in a `LIKE` pattern without `ESCAPE`, if any. */
  likeEscape: string | undefined
  /** Whether `LIKE` may match differently on each connection: a pattern's value then isn't reused by a read on another
   *  connection. */
  likeVariesByConnection: boolean
  /** Whether a `USING` takes the first of two columns it may name, which no `USING` before it paired: else the query
   *  fails. */
  usingTakesFirst: boolean
  /** The functions, operators (`||`) and casts (`::date`) the matcher computes itself, by name. */
  functions: ReadonlyMap<string, ScalarFunction>
  /** The items of an array from its text form, on a database that has arrays. */
  itemsOf?(array: string): (string | null)[]
  /** `COLLATE name`; `undefined` when the matcher doesn't reproduce how it compares. */
  collate(name: string): Collation | undefined
  /** The text form of `expression`'s value, which the matcher compares (`compareValues()`). A value of `column` the
   *  matcher can't compare as the column's other values comes as another value than text, which it takes as unknown. */
  text(expression: string, column?: Column): string
  /** The text form of each of `expressions`, as a JSON array, as text. */
  jsonArray(expressions: string[]): string
  /** The values of `expression` over the rows of a query, as a JSON array (`[]` without rows), as text. */
  jsonAgg(expression: string): string
  /** What a query of ours selects to get the value of an operand compared as `comparison` says, in its text form;
   *  `undefined` when the matcher doesn't reproduce the comparison. */
  operand(
    expression: string,
    node: Node,
    comparison: Comparison,
    catalog: Pick<Catalog, 'domainBases' | 'sessionFunctions'>,
  ): string | undefined
  /** Postgres: whether an operand is a `text` as written: `'a'::text`, `current_setting(…)`. */
  isText?(node: Node, catalog: Pick<Catalog, 'sessionFunctions'>): boolean
}

/** How a predicate compares an operand: with a value of `as`'s type, as a `LIKE` pattern, element by element
 *  (`= ANY(…)`), only for `NULL`, or with a value of `as`'s type computed from rows (an aggregate's), which SQLite
 *  compares without converting either side. An untyped operand, a parameter or a quoted constant, is read as `as`'s
 *  type. A typed one, a cast or a number, is compared with it only when it has that type: otherwise Postgres compares
 *  both as some other type (a `numeric` column with a `float8` as `float8`), which the matcher doesn't reproduce. */
type Comparison = {
  as?: Pick<ValueType, 'sqlType' | 'base' | 'category'>
  form?: 'pattern' | 'list' | 'nullness' | 'computed'
}

/** A token of a statement's text, at offsets in the dialect's own form; `word`: a keyword or a name, in lower case. */
type StatementToken = { text: string; start: number; end: number; word?: string | undefined }

/** Each token outside parentheses, with its index: the parentheses and what they hold are skipped. */
function* topLevel<T extends StatementToken>(tokens: readonly T[]): Generator<[index: number, token: T]> {
  let depth = 0
  for (const [i, token] of tokens.entries()) {
    if (token.text === '(') depth++
    else if (token.text === ')') depth--
    else if (depth === 0) yield [i, token]
  }
}

/** `Dialect.topLevelFrom()` over the statement's tokens. */
function topLevelFromIn(tokens: readonly StatementToken[]): number | undefined {
  let seenSelect = false
  let previous: string | undefined
  let penultimate: string | undefined
  for (const [, token] of topLevel(tokens)) {
    // `a IS [NOT] DISTINCT FROM b` compares two values.
    const comparing = previous === 'distinct' && (penultimate === 'is' || penultimate === 'not')
    penultimate = previous
    previous = token.word
    if (token.word === 'select') seenSelect = true
    else if (seenSelect && token.word === 'from' && !comparing) return token.start
  }
  return undefined
}

/** `Dialect.fromClauseAt()` over the statement's tokens: where the clause starts, and where it ends (`undefined`: with
 *  the text), before a `;`, a `)` closing a parenthesis around it, or a keyword of `after` at its own depth. */
function fromClauseIn(
  tokens: readonly StatementToken[],
  location: number,
  after: ReadonlySet<string>,
): { start: number; end: number | undefined } | undefined {
  const from = tokens.findLastIndex((t) => t.start < location && t.word === 'from')
  const fromToken = tokens[from]
  if (!fromToken) return undefined
  const { start } = fromToken
  let depth = 0
  for (const token of tokens.slice(from + 1)) {
    if (token.text === '(') depth++
    else if (token.text === ')' && depth > 0) depth--
    else if (token.text === ')' || (depth === 0 && (token.text === ';' || after.has(token.word ?? ''))))
      return { start, end: token.start }
  }
  return { start, end: undefined }
}

/** `Dialect.parenthesizedAt()` over the statement's tokens: where the parenthesis opens, and where it closes. */
function parenthesizedIn(
  tokens: readonly StatementToken[],
  location: number,
): { start: number; end: number } | undefined {
  const open = tokens.findIndex((t) => t.start >= location && t.text === '(')
  const opening = tokens[open]
  if (!opening) return undefined
  let depth = 0
  for (const token of tokens.slice(open)) {
    if (token.text === '(') depth++
    else if (token.text === ')') depth--
    if (depth === 0) return { start: opening.start, end: token.end }
  }
  return undefined
}
