export { CannotLower, firstIdentifier, firstSpan, identifier, lastName, objectName, present, variant, writeTarget }

import { foldAscii } from '../../core/collation.js'
import { assert } from '../../util/assert.js'
import type { Ast, Span } from './parser.js'

/** A construct the lowering doesn't know: the statement is read as reading, or writing, anything. */
class CannotLower extends Error {}

/** Whether serde wrote a field the statement has: an absent one is `null`, `false` or empty. */
function present(value: unknown): boolean {
  return value !== null && value !== undefined && value !== false && !(Array.isArray(value) && value.length === 0)
}

/** A serde enum value: `"Unit"` or `{ Variant: value }`. */
function variant(node: Ast | string): [string, any] {
  if (typeof node === 'string') return [node, undefined]
  const [entry] = Object.entries(node)
  return entry as [string, any]
}

/** The table an `INSERT`, `UPDATE` or `DELETE` writes, by name; `undefined` when it writes through a join or a
 *  function. */
function writeTarget(statement: Ast): { schemaname?: string; relname: string } | undefined {
  const [kind, write] = variant(statement)
  const single = (tables: Ast[] | undefined) => {
    const [only, ...more] = tables ?? []
    const table = only?.relation?.Table
    return only && more.length === 0 && !only.joins?.length && table && !table.args ? (table.name as Ast[]) : undefined
  }
  let name: Ast[] | undefined
  if (kind === 'Insert') name = write.table?.TableName as Ast[] | undefined
  else if (kind === 'Update') name = single([write.table])
  else if (kind === 'Delete' && !write.tables?.length && !write.using)
    name = single(write.from?.WithFromKeyword ?? write.from?.WithoutKeyword)
  const parts = name && objectName(name)
  if (!parts || parts.length > 2) return undefined
  const [first, second] = parts
  if (second !== undefined) return { schemaname: first, relname: second }
  assert(first !== undefined)
  return { relname: first }
}

/** A name as SQLite matches it: ASCII letters in any case are the same. */
function identifier(ident: Ast | undefined): string {
  if (typeof ident?.value !== 'string') throw new CannotLower('name')
  return foldAscii(ident.value)
}

/** The parts of a dotted name (`main.todos`). */
function objectName(parts: Ast[]): string[] {
  return parts.map((part) => identifier(part.Identifier))
}

/** The last part of a dotted name: `todos` of `main.todos`. */
function lastName(parts: Ast[]): string {
  const name = objectName(parts).at(-1)
  assert(name !== undefined)
  return name
}

function firstIdentifier(parts: Ast[]): Ast {
  const [first] = parts
  assert(first)
  return first.Identifier
}

/** The span of a node's first token: serde writes a node's fields in source order, so it is the first span found. */
function firstSpan(node: unknown): Span | undefined {
  if (Array.isArray(node)) {
    for (const item of node) {
      const span = firstSpan(item)
      if (span) return span
    }
  } else if (node && typeof node === 'object') {
    if ('span' in node && (node as { span: Span }).span.start) return (node as { span: Span }).span
    for (const value of Object.values(node)) {
      const span = firstSpan(value)
      if (span) return span
    }
  }
  return undefined
}
