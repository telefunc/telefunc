export {
  applyPlan,
  changesOf,
  keptPlans,
  unloggedChanges,
  unknownChanges,
  anyRowOf,
  changesPath,
  changesSession,
  changesSchema,
  withSessionSet,
  readsOrWritesRows,
  writesRows,
  holdsTransitions,
  sessionChangeOf,
}

// What a statement did, as its plan tells: to its connection's session, and to the rows of tables.

import type { Catalog, Table } from '../core/catalog.js'
import { tablesChangedBy } from '../core/effects.js'
import { ANY_TABLE, SCHEMA_CHANGE, UNNAMED, type Change } from '../core/vocabulary.js'
import type { ConnectionSession } from './connection.js'
import { ofRows, plansOf, type ChangedTables, type Plan, type TransactionPlan } from './plan.js'
import { setConfigsChange, type RoleChange, type SettingsChange } from './sessionSettings.js'

/** Tells `session` what `plan`, one statement, did to it once it succeeded. */
function applyPlan(plan: Plan, session: ConnectionSession): void {
  const { role, settings } = sessionChangeOf(plan)
  if (role) session.roleChanged(role)
  if (settings) session.settingsChanged(settings)
  if (plan.kind === 'transaction') transition(session, plan)
  if (plan.kind === 'unknownWrite' && plan.schemaChange) session.schemaChanged()
  if (plan.kind === 'temporaryTable') session.temporaryCreated(plan.name, plan.untilCommit)
  // Set up again before the connection's next statement.
  if (plan.kind === 'tempDropped') session.changeLog = undefined
}

function transition(session: ConnectionSession, plan: TransactionPlan): void {
  switch (plan.action) {
    case 'begin':
      return session.begin(plan.snapshotPer)
    case 'commit':
      return session.commit(plan.chain)
    case 'rollback':
      return session.rollback(plan.chain)
    case 'savepoint':
      return session.savepoint(plan.savepoint)
    case 'release':
      return session.release(plan.savepoint)
    case 'rollbackTo':
      return session.rollbackTo(plan.savepoint)
  }
}

/** What `plan`, one statement that isn't a single captured write, changed. */
function changesOf(plan: Plan, catalog: Catalog): Change[] {
  switch (plan.kind) {
    case 'unknownWrite':
      if (plan.schemaChange) return [SCHEMA_CHANGE]
      return unknownChanges(plan.tables)
    case 'write':
      return anyRowOf(plan.table, catalog)
    case 'logged':
      return unknownChanges(plan.also)
    case 'read':
    case 'transaction':
    case 'session':
    case 'none':
    case 'temporaryTable':
    case 'tempDropped':
    case 'several':
      return []
  }
}

/** The statements of `plan` that may still have changed rows when it failed on SQLite: in a text of several, those
 *  before the one that failed, and a write's rows changed before its conflict when an `OR FAIL` kept them. Any other
 *  failure undid the statement (`undoneByFailure`). */
function keptPlans(plan: Plan): Plan[] {
  const inText = plan.kind === 'several'
  return plansOf(plan).filter((p) => writesRows(p) && (inText || !undoneByFailure(p)))
}

function writesRows(plan: Plan): boolean {
  return plan.kind === 'logged' || plan.kind === 'write' || plan.kind === 'unknownWrite'
}

function undoneByFailure(plan: Plan): boolean {
  return (plan.kind === 'write' || plan.kind === 'unknownWrite') && plan.undoneByFailure === true
}

/** The changes of a write whose rows in the change log weren't read: any row of the tables it may change. */
function unloggedChanges(plan: Plan): Change[] {
  return plansOf(plan).flatMap((p) => {
    if (p.kind !== 'logged' && p.kind !== 'unknownWrite') return []
    return unknownChanges(p.tables)
  })
}

function changesSchema(plan: Plan): boolean {
  return plansOf(plan).some((p) => p.kind === 'unknownWrite' && p.schemaChange)
}

/** Changes to any row of each of `tables`: of the tables the transaction locked, once known, for `'unnamed'`. */
function unknownChanges(tables: ChangedTables): Change[] {
  if (tables === 'unnamed') return [UNNAMED]
  if (tables === 'all') return [ANY_TABLE]
  return [...tables].map((table) => ({ table, kind: 'unknown' }))
}

/** Changes to any row of `table`, and of the tables a write to it changes in turn. */
function anyRowOf(table: Table, catalog: Catalog): Change[] {
  return unknownChanges(ofRows(tablesChangedBy([[table.id, undefined]], catalog)))
}

/** How a statement changes its session's role and settings. */
function sessionChangeOf(plan: Plan): { role?: RoleChange; settings?: SettingsChange } {
  switch (plan.kind) {
    case 'read':
    case 'session':
    case 'unknownWrite':
      return plan
    case 'write':
    case 'transaction':
    case 'none':
    case 'temporaryTable':
    case 'tempDropped':
    case 'several':
    case 'logged':
      return {}
  }
}

/** Whether `plan`, one statement, may change its session's role or settings. */
function changesSession(plan: Plan): boolean {
  const { role, settings } = sessionChangeOf(plan)
  return role !== undefined || settings !== undefined
}

/** Whether `plan` may change how its session's `search_path` resolves names, if only until its transaction ends: it
 *  sets it, or the role, which may use other schemas. */
function changesPath(plan: Plan): boolean {
  return plansOf(plan).some((p) => {
    const { role, settings } = sessionChangeOf(p)
    return (
      role !== undefined ||
      (settings !== undefined && (settings.searchPath !== undefined || settings.scope === 'reset'))
    )
  })
}

/** `plan` with how its `set_config()` calls change its session, from the values they're given (`Plan.setConfigs`). */
function withSessionSet(plan: Plan, values: readonly unknown[]): Plan {
  // Several statements in one text take no parameters.
  if (plan.kind === 'several') return { ...plan, plans: plan.plans.map((p) => withSessionSet(p, [])) }
  if (plan.kind !== 'unknownWrite' || !plan.setConfigs) return plan
  const { role, settings } = setConfigsChange(plan.setConfigs, values)
  return { ...(role && { role }), ...plan, settings: plan.settings ?? settings }
}

/** Whether `plan` is a text of several statements, some of them a transaction's own (`BEGIN`, `SAVEPOINT`, …). */
function holdsTransitions(plan: Plan): boolean {
  return plan.kind === 'several' && plan.plans.some((each) => each.kind === 'transaction')
}

function readsOrWritesRows(plan: Plan): boolean {
  return plan.kind === 'read' || plan.kind === 'write' || (plan.kind === 'unknownWrite' && !plan.schemaChange)
}
