export { rowSecurityOf }

import type { RowSecurity, Table } from '../../../core/catalog.js'
import { sqlString, type Node } from '../../../core/tree.js'
import { parseStatements } from '../sql.js'
import type { CatalogRow } from './query.js'

/** The commands of the policies a `SELECT` applies (`pg_policy.polcmd`): `ALL` and `SELECT`. */
const READ_COMMANDS = new Set(['*', 'r'])

/** `Table.rowSecurity`. A policy without `USING` shows no row, and hides none. */
function rowSecurityOf({ policies }: CatalogRow['tables'][number], { sqlName }: Table): RowSecurity {
  // False for a superuser, a role with `BYPASSRLS`, and the table's owner unless it's forced.
  const active = `row_security_active(${sqlString(sqlName)}::text)`
  const read: RowSecurity['policies'] = []
  for (const [command, permissive, roles, using] of policies ?? []) {
    if (!READ_COMMANDS.has(command) || using === null) continue
    const forRoles = roles.map((role) => `pg_has_role(${role}::oid, 'USAGE')`)
    let applies = active
    if (forRoles.length > 0) applies = `(${active} AND (${forRoles.join(' OR ')}))`
    read.push({ permissive, applies, using: conditionOf(using) })
  }
  return { active, policies: read }
}

/** A policy's condition; one the parser can't read is a node no part of the matcher knows. */
function conditionOf(using: string): Node {
  const [statement] = parseStatements(`SELECT 1 WHERE ${using}`) ?? []
  return withoutScalarSubqueries(statement?.SelectStmt.whereClause ?? {}) as Node
}

/** The clauses a `SELECT` computing one value has besides its select list. */
const VALUE_CLAUSES = new Set(['targetList', 'limitOption', 'op'])

/** `node` with each subquery that only computes a value as that value: `(SELECT auth.uid())`, which Postgres computes once
 *  for a statement rather than for each row, as `auth.uid()`. */
function withoutScalarSubqueries(node: unknown): unknown {
  if (Array.isArray(node)) return node.map(withoutScalarSubqueries)
  if (!node || typeof node !== 'object') return node
  const { SubLink: subquery } = node as Node
  const select = subquery?.subLinkType === 'EXPR_SUBLINK' && (subquery.subselect.SelectStmt as Node)
  if (select && Object.keys(select).every((clause) => VALUE_CLAUSES.has(clause)))
    return withoutScalarSubqueries(select.targetList[0].ResTarget.val)
  return Object.fromEntries(Object.entries(node).map(([key, value]) => [key, withoutScalarSubqueries(value)]))
}
