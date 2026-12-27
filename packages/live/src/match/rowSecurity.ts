export { rowSecurityCondition }

import type { Column, RowSecurity } from '../core/catalog.js'
import { unqualifiedName, type Node } from '../core/tree.js'
import { allOf, anyOf, compileCondition, negated, type Condition } from './condition.js'
import type { Operands } from './operands.js'
import { FALSE, TRUE, UNKNOWN } from './truth.js'

/** Whether a read sees a row of a table with row-level security, whose columns are `columns`. The database tells with
 *  the read's operands which policies apply to its role, and what the settings they name are. */
function rowSecurityCondition(
  { active, policies }: RowSecurity,
  columns: ReadonlyMap<string, Column>,
  operands: Operands,
): Condition {
  const resolve = (ref: Node) => columns.get(unqualifiedName(ref.ColumnRef.fields))
  const permissive: Condition[] = []
  const restrictive: Condition[] = []
  for (const policy of policies) {
    const applies = holds(policy.applies, operands)
    // One that doesn't apply may name a setting the session doesn't have: asked, it would fail.
    const lets = compileCondition(policy.using, resolve, operands.where(policy.applies))
    if (policy.permissive) permissive.push(allOf([applies, lets]))
    else restrictive.push(anyOf([negated(applies), lets]))
  }
  return anyOf([negated(holds(active, operands)), allOf([anyOf(permissive), ...restrictive])])
}

/** Whether `sql`, a condition on the session alone, holds. */
function holds(sql: string, operands: Operands): Condition {
  const index = operands.asked(sql)
  return (_, values) => {
    if (values[index] === undefined) return UNKNOWN
    return values[index] === 'true' ? TRUE : FALSE
  }
}
