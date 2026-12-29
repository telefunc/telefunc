export { writtenTables }
export type { Names }

import { union, type Catalog, type Table, type Write, type Written } from '../../../core/catalog.js'
import { tablesChangedBy } from '../../../core/effects.js'
import { isTemporary, walk, type Node, type RangeVar } from '../../../core/tree.js'
import type { TableSet } from '../../../core/vocabulary.js'

/** What a statement's names name: tables of `catalog`, unqualified ones by `searchPath`, the `search_path` of the session
 *  sending it (`undefined` when unknown). */
type Names = { catalog: Catalog; searchPath: readonly string[] | undefined }

/** The tables a statement may write: those its `INSERT`, `UPDATE`, `DELETE`, `MERGE`, `COPY`, `TRUNCATE` and `REFRESH`
 *  write, but for the temporary ones of their session, with what their writes reach, and what reading the tables it
 *  names writes (`Table.writes`). */
function writtenTables(statement: Node, { catalog, searchPath }: Names): TableSet {
  const written: Written[] = []
  const read: Table[] = []
  const queries = new Set<string>()
  const named: { name: RangeVar; writes?: (Write | undefined)[] }[] = []
  let cascade = false
  walk(statement, (key, value) => {
    if (key === 'CommonTableExpr') queries.add(value.ctename)
    else if (key === 'RangeVar' && value.relname) named.push({ name: value as RangeVar })
    else if (key === 'TruncateStmt') {
      cascade = value.behavior === 'DROP_CASCADE'
      for (const name of value.relations as Node[]) named.push({ name: name.RangeVar, writes: ['truncate'] })
    } else if (value.relation) {
      const writesOf = TARGET_WRITES.get(key)
      if (writesOf) named.push({ name: value.relation, writes: writesOf(value) })
    }
  })
  for (const { name, writes } of named) {
    const tables = catalog.named(name, searchPath)
    if (isTemporary(name, catalog.temporary)) continue
    // A name the catalog doesn't know may be a `WITH` query's, which writes nothing.
    if (tables.length === 0 && !writes && !name.schemaname && queries.has(name.relname)) continue
    if (tables.length === 0) return 'all'
    read.push(...tables)
    for (const table of tables) for (const write of writes ?? []) written.push([table.id, write])
  }
  // `TRUNCATE … CASCADE` empties the tables referencing those it empties, whatever their foreign keys' actions.
  // A table this adds to `written` is reached by the loop too.
  if (cascade)
    for (const [emptied] of written) {
      const table = catalog.tables.get(emptied)
      if (!table) return 'all'
      for (const { table: id } of table.referencedBy)
        if (!written.some(([other]) => other === id)) written.push([id, 'truncate'])
    }
  const reached = reachedBy(read, catalog)
  return union([tablesChangedBy(written, catalog), ...reached.flatMap((table) => table.writes ?? [])])
}

/** The tables reading `read` reaches: a read of a view or of a table with row level security policies calls the
 *  functions they call. */
function reachedBy(read: Table[], catalog: Catalog): Table[] {
  const reached: Table[] = []
  for (const table of read) {
    if (table.alsoReads === 'all') return [...catalog.tables.values()]
    reached.push(table)
    for (const id of table.alsoReads) {
      const also = catalog.tables.get(id)
      if (also) reached.push(also)
    }
  }
  return reached
}

/** The write each `WHEN` clause of a `MERGE` makes; `DO NOTHING` makes none, and another any kind. */
const MERGE_WRITES: Record<string, Write[]> = {
  CMD_INSERT: ['insert'],
  CMD_UPDATE: ['update'],
  CMD_DELETE: ['delete'],
  CMD_NOTHING: [],
}

/** The writes of each statement writing the rows of its `relation`: any kind (`undefined`) when unknown. */
const TARGET_WRITES = new Map<string, (node: Node) => (Write | undefined)[]>([
  ['InsertStmt', insertWrites],
  ['UpdateStmt', () => ['update']],
  ['DeleteStmt', () => ['delete']],
  ['MergeStmt', mergeWrites],
  ['CopyStmt', () => ['insert']],
  ['RefreshMatViewStmt', () => ['update']],
])

function insertWrites(node: Node): Write[] {
  if (node.onConflictClause?.action === 'ONCONFLICT_UPDATE') return ['insert', 'update']
  return ['insert']
}

function mergeWrites(node: Node): (Write | undefined)[] {
  const clauses = (node.mergeWhenClauses ?? []) as Node[]
  return clauses.flatMap(({ MergeWhenClause: clause }) => MERGE_WRITES[clause.commandType] ?? [undefined])
}
