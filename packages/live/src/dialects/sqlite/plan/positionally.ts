export { positionally }

import type { Table } from '../../../core/catalog.js'
import { topLevel } from '../../../core/dialect.js'
import { quote } from '../../../core/tree.js'
import { HIDDEN_PREFIX } from '../../../core/vocabulary.js'
import { assert } from '../../../util/assert.js'
import type { PositionalWrite } from '../../../engine/plan.js'
import { SQLITE } from '../dialect.js'
import type { Ast } from '../parser.js'
import { tokensOf } from '../tokens.js'

/** `write` with each column of its own `RETURNING` aliased by its position (a `*` spelled out, an alias dropped), then
 *  `image`, and a read of no rows giving the names SQLite gives those columns; `undefined` when the list can't be cut
 *  into its items. */
function positionally(write: Ast, text: string, table: Table, image: string): PositionalWrite | undefined {
  const items = (write.returning ?? []) as Ast[]
  const end = SQLITE.statementEnd(text)
  const pieces: string[] = []
  let clause: number | undefined
  let from: number | undefined
  for (const [, token] of topLevel(tokensOf(text.slice(0, end)))) {
    if (token.word === 'returning') {
      clause = token.start
      from = token.end
      pieces.length = 0
    } else if (from !== undefined && token.text === ',') {
      pieces.push(text.slice(from, token.start).trim())
      from = token.end
    }
  }
  if (from !== undefined) pieces.push(text.slice(from, end).trim())
  if (pieces.length !== items.length) return undefined
  const columns: string[] = []
  for (const [i, item] of items.entries()) {
    const piece = pieces[i]
    assert(piece !== undefined)
    if (item.Wildcard || item.QualifiedWildcard) columns.push(...table.columns.map((c) => quote(c.name)))
    else if (item.ExprWithAlias) columns.push(withoutAlias(piece))
    else columns.push(piece)
  }
  const keys = columns.map((_, i) => `${HIDDEN_PREFIX}r${i}`)
  const list = [...columns.map((column, i) => `${column} AS "${keys[i]}"`), image].join(', ')
  let before = `${text.slice(0, end)} `
  if (clause !== undefined) before = text.slice(0, clause)
  const sent = SQLITE.bindParams(`${before}RETURNING ${list}${text.slice(end)}`)
  if (pieces.length === 0) return { ...sent, keys }
  const names = SQLITE.bindParams(`SELECT ${pieces.join(', ')} FROM ${table.sqlName} LIMIT 0`)
  return { ...sent, keys, names }
}

/** An aliased item's expression: its text without its alias, nor the `AS` before it. */
function withoutAlias(item: string): string {
  const [before, alias] = tokensOf(item).slice(-2)
  assert(before && alias)
  if (before.word === 'as') return item.slice(0, before.start).trim()
  return item.slice(0, alias.start).trim()
}
