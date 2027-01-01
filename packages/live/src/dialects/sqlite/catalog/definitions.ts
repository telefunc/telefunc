export { definitionOf, declaredCollation, keysOf, wordsOf, wordsAfter }
export type { Definition, Key }

import { foldAscii } from '../../../core/collation.js'
import { parseSqlite, type Ast } from '../parser.js'
import { identifier, objectName } from '../ast.js'
import { tokensOf } from '../tokens.js'
import type { CatalogRow } from './query.js'

/** The collation of `column`; `undefined` when the definition can't be read. */
function declaredCollation(definition: Definition | undefined, column: string): string | undefined {
  if (!definition) return undefined
  if (definition.kind === 'virtual') return 'binary'
  return definition.collations.get(column) ?? 'binary'
}

/** A table's `CREATE TABLE`: a virtual table's, whose module tells its columns, or an ordinary table's. */
type Definition = {
  /** A constraint's conflict clause is `REPLACE`: an `INSERT` or `UPDATE` may delete the rows it conflicts with. */
  conflictReplace: boolean
  /** A constraint's conflict clause is `FAIL`: a write that fails keeps the rows it changed before. */
  conflictFail: boolean
} & ({ kind: 'virtual' } | OrdinaryTable)

type OrdinaryTable = {
  kind: 'ordinary'
  /** Of its columns, by name. */
  collations: Map<string, string>
  /** An `ANY` column has no affinity. */
  strict: boolean
  /** An `INTEGER PRIMARY KEY DESC` isn't the rowid, and may be `NULL`. */
  descendingKey: boolean
}

/** What a table's `CREATE TABLE` tells beyond the pragmas; `undefined` when it can't be read. */
function definitionOf(sql: string | null): Definition | undefined {
  if (!sql) return undefined
  const words = wordsOf(sql)
  const conflicts = wordsAfter(words, 'conflict')
  const conflictReplace = conflicts.includes('replace')
  const conflictFail = conflicts.includes('fail')
  if (words[1] === 'virtual') return { kind: 'virtual', conflictReplace, conflictFail }
  const table = parseSqlite(sql)?.statements[0]?.CreateTable
  if (!table) return undefined
  const collations = new Map<string, string>()
  for (const column of table.columns as Ast[]) {
    for (const { option } of column.options as Ast[]) {
      if (option.Collation) collations.set(identifier(column.name), objectName(option.Collation).join('.'))
    }
  }
  const descendingKey = wordsAfter(words, 'key').includes('desc')
  const strict = table.sqlite_table_options.options.includes('Strict')
  return { kind: 'ordinary', collations, conflictReplace, conflictFail, descendingKey, strict }
}

/** The words of `sql`, in lower case. */
function wordsOf(sql: string): string[] {
  return tokensOf(sql)
    .map((t) => t.word)
    .filter((word) => word !== undefined)
}

/** The word right after each `word` (`ON CONFLICT FAIL`, `RAISE(FAIL, …)`). */
function wordsAfter(words: string[], word: string): string[] {
  const after: string[] = []
  for (const [i, w] of words.entries()) {
    const next = words[i + 1]
    if (w === word && next) after.push(next)
  }
  return after
}

/** `column` and `parentColumn` only for a key of one column. */
type Key = { parent: string; column?: string; parentColumn?: string; onDelete: string; onUpdate: string }

const ACTIONS: Record<string, string> = { CASCADE: 'c', 'SET NULL': 'n', 'SET DEFAULT': 'd' }

/** A table's foreign keys of one column (`pragma_foreign_key_list` lists a key of several columns once per column). */
function keysOf(rows: CatalogRow['tables'][number]['keys']): Key[] {
  const columnsPerKey = new Map<number, number>()
  for (const [id] of rows) columnsPerKey.set(id, (columnsPerKey.get(id) ?? 0) + 1)
  return rows.flatMap(([id, parent, column, parentColumn, onUpdate, onDelete], i): Key[] => {
    if (rows.findIndex(([other]) => other === id) !== i) return []
    const key: Key = { parent, onDelete: ACTIONS[onDelete] ?? 'a', onUpdate: ACTIONS[onUpdate] ?? 'a' }
    if (columnsPerKey.get(id) !== 1) return [key]
    key.column = foldAscii(column)
    if (parentColumn) key.parentColumn = foldAscii(parentColumn)
    return [key]
  })
}
