export { createdTemporary, isOfTemporary }

import type { Catalog } from '../../../core/catalog.js'
import { isTemporary, names as namesOf, type Node, type RangeVar } from '../../../core/tree.js'
import type { Plan } from '../../../engine/plan.js'
import { writtenTables, type Names } from './writtenTables.js'

// A temporary table is its session's own: nothing done to it changes what another one reads.

/** The plan of a `CREATE TABLE`, `CREATE TABLE … AS` or `SELECT … INTO` creating a temporary table; `undefined` when it
 *  creates another one, or its query may write. */
function createdTemporary(kind: string, node: Node, names: Names): Plan | undefined {
  const { rel, onCommit } = (node.into ?? node.intoClause ?? { rel: node.relation, onCommit: node.oncommit }) as Node
  if (rel.relpersistence !== 't' && rel.schemaname !== 'pg_temp') return undefined
  if (kind === 'CreateTableAsStmt' && !node.query.SelectStmt) return undefined
  let { query } = node
  if (kind === 'SelectStmt') query = { ...node, intoClause: undefined }
  const written = writtenTables(query, names)
  if (written === 'all' || written.size > 0) return undefined
  return { kind: 'temporaryTable', name: rel.relname, untilCommit: onCommit === 'ONCOMMIT_DROP' }
}

/** Whether a `CREATE INDEX`, `ALTER TABLE` or `DROP` changes temporary tables of its session alone. */
function isOfTemporary({ relation, objects, removeType }: Node, catalog: Catalog): boolean {
  if (relation) return isTemporary(relation, catalog.temporary)
  if (removeType !== 'OBJECT_TABLE') return false
  return (objects as Node[]).every((object) => {
    const [relname, schemaname] = namesOf(object.List.items).toReversed()
    return isTemporary({ relname, schemaname } as RangeVar, catalog.temporary)
  })
}
