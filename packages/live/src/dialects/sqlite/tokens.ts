export { nameOf, numberParams, paramValues, tokensOf }

import { foldAscii } from '../../core/collation.js'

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

const TOKENS = [
  // Whitespace and comments, which are skipped.
  /\s+|--[^\n]*|\/\*[\s\S]*?(?:\*\/|$)/u,
  // Quoted strings and names.
  /'(?:[^']|'')*'?|"(?:[^"]|"")*"?|`(?:[^`]|``)*`?|\[[^\]]*\]?/u,
  // Blobs.
  /[xX]'[^']*'?/u,
  // Parameters.
  /\?\d*|[:@$][\p{L}\p{N}_$]+/u,
  // Numbers.
  /\d[\d.]*(?:[eE][+-]?\d+)?|\.\d+(?:[eE][+-]?\d+)?/u,
  // Words, then any other character.
  /[\p{L}_][\p{L}\p{N}_$]*|[\s\S]/u,
]
const TOKEN = new RegExp(TOKENS.map(({ source }) => source).join('|'), 'uy')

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

/** A name (`name`, `"name"`, `'name'`, `` `name` ``, `[name]`) as SQLite matches it: ASCII letters in any case are the
 *  same. */
function nameOf(text: string): string {
  const close = QUOTES.get(text.charAt(0))
  if (!close || text.length < 2 || !text.endsWith(close)) return foldAscii(text)
  const name = text.slice(1, -1)
  if (close === ']') return foldAscii(name)
  return foldAscii(name.replaceAll(close + close, close))
}

const QUOTES = new Map([
  ['"', '"'],
  ["'", "'"],
  ['`', '`'],
  ['[', ']'],
])
