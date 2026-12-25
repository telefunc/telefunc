export {
  decide,
  ofUnknownSchema,
  eventsOf,
  apply,
  changesOf,
  keptPlans,
  unloggedChanges,
  unknownChanges,
  changesPath,
  withSessionSet,
  readsOrWritesRows,
}
export type { Decision, Facts, SessionEvent }

import type { Catalog, RoleAccess } from '../core/catalog.js'
import { tablesChangedBy } from '../core/effects.js'
import { SCHEMA_CHANGE, UNNAMED, type Change } from '../core/vocabulary.js'
import type { ConnectionSession, SessionOwner } from './connection.js'
import type { LiveQuery } from './liveQuery.js'
import {
  ofRows,
  plansOf,
  setConfigsChange,
  type ChangedTables,
  type Plan,
  type ReadPlan,
  type RoleChange,
  type SettingsChange,
  type TransactionPlan,
  type UnknownWritePlan,
  type WritePlan,
} from './plan.js'

/** What `decide()` knows besides the statement's plan and its connection's session. */
type Facts = {
  /** The statement may be sent rewritten: its writes captured row by row, its reads bounded by their result. */
  rewrite: boolean
  /** The `.live()` query it runs in. */
  live: LiveQuery | undefined
  /** Postgres: a connection's role, and the tables its transaction locked, can be asked (`Engine.session`). */
  asksSession: boolean
  /** SQLite: each connection logs the rows its statements change (`Engine.changeLog`). */
  logged: boolean
  /** What each role sees, by role name. */
  access: ReadonlyMap<string, RoleAccess>
}

/** How a statement is sent, and what is learned from it. */
type Decision =
  /** A read, sent with its hidden columns when `ReadPlan.liveText` holds them. `asksRole`: in a `.live()` query, its
   *  connection's role, or what the role sees, is asked first, and the statement planned again. */
  | { kind: 'read'; plan: ReadPlan; asksRole: boolean }
  /** A write sent with images of the rows it writes (`WritePlan.text`). */
  | { kind: 'widenedWrite'; plan: WritePlan }
  /** A `COMMIT`, after the queries naming the tables its transaction changed without the catalog naming them. */
  | { kind: 'commit'; chain: boolean }
  /** A statement of a `.live()` query the parser can't read: watched as reading every table. */
  | { kind: 'readOfAnything'; plan: UnknownWritePlan; live: LiveQuery }
  /** A write outside a transaction to tables the catalog can't name: sent in a transaction of ours, whose locks name
   *  them. */
  | { kind: 'ownTransaction'; plan: UnknownWritePlan }
  /** Sent as written: once it ran, it changed what its plan may change. `readsLog`: then the rows the change log holds
   *  are read; `asksRole`: its connection's role is asked first, and the statement planned again. */
  | { kind: 'asWritten'; plan: Plan; readsLog: boolean; asksRole: boolean }

/** What a statement that succeeded did to its connection's session (`apply()`). */
type SessionEvent =
  | { kind: 'transaction'; plan: TransactionPlan }
  | { kind: 'role'; change: RoleChange }
  | { kind: 'settings'; change: SettingsChange }
  | { kind: 'schema' }
  | { kind: 'tempDropped' }

/** How to send a statement planned as `plan` on a connection whose session is `session`. */
function decide(plan: Plan, session: ConnectionSession, facts: Facts): Decision {
  switch (plan.kind) {
    case 'read':
      return decideRead(plan, session, facts)
    case 'write':
      // Sent as written, a write changes its table as a whole.
      if (facts.rewrite && widens(plan, session, facts)) return { kind: 'widenedWrite', plan }
      return asWritten(plan, session, facts)
    case 'transaction':
      if (plan.action === 'commit') return { kind: 'commit', chain: plan.chain }
      return asWritten(plan, session, facts)
    case 'unknownWrite':
      if (plan.unread && facts.live) return { kind: 'readOfAnything', plan, live: facts.live }
      if (facts.rewrite && plan.tables === 'unnamed' && facts.asksSession && !session.isOpen())
        return { kind: 'ownTransaction', plan }
      return asWritten(plan, session, facts)
    case 'session':
    case 'none':
    case 'tempDropped':
    case 'several':
    case 'logged':
      return asWritten(plan, session, facts)
  }
}

/** `plan` for a transaction that may see another schema than the one it was planned with (Postgres): what it reads isn't
 *  known, nor what it writes, which the transaction's locks name. */
function ofUnknownSchema(plan: Plan): Plan {
  switch (plan.kind) {
    case 'read':
      return { ...sessionChangeOf(plan), kind: 'unknownWrite', tables: 'unnamed', schemaChange: false, unread: true }
    case 'write':
      return { kind: 'unknownWrite', tables: 'unnamed', schemaChange: false }
    case 'unknownWrite':
      return plan.schemaChange ? plan : { ...plan, tables: 'unnamed' }
    case 'several':
      return { ...plan, plans: plan.plans.map(ofUnknownSchema) }
    case 'transaction':
    case 'session':
    case 'none':
    case 'tempDropped':
    case 'logged':
      return plan
  }
}

/** A read's hidden columns, and the query of its state, read columns of the tables of its aliases besides those the app
 *  reads: sent only when its connection's role may read every column of them (Postgres), which a `.live()` query asks
 *  first when unknown. */
function decideRead(plan: ReadPlan, session: ConnectionSession, facts: Facts): Decision {
  const bare = { kind: 'read', plan: { ...plan, liveText: undefined }, asksRole: false } as const
  if (!facts.rewrite || !plan.liveText) return bare
  if (!facts.asksSession) return { kind: 'read', plan, asksRole: false }
  const role = session.role()
  const access = role === null ? undefined : facts.access.get(role)
  if (!access) return { ...bare, asksRole: facts.live !== undefined }
  const readable = plan.shape.aliases.every((alias) => access.tables.get(alias.table.id)?.readable !== undefined)
  return readable ? { kind: 'read', plan, asksRole: false } : bare
}

function asWritten(plan: Plan, session: ConnectionSession, facts: Facts): Decision {
  // On a connection with a change log, a write reads the rows logged since the last ones read, whether it succeeded
  // or failed. Not read, it changed what it may have changed.
  const readsLog = facts.logged && (plan.kind === 'logged' || plan.kind === 'unknownWrite' || plan.kind === 'several')
  // The role, and what it sees unless known: one round trip.
  const asksRole = facts.asksSession && facts.rewrite && plan.kind === 'write' && session.role() === null
  return { kind: 'asWritten', plan, readsLog, asksRole }
}

/** Whether `plan`'s widened `RETURNING` gives the same answer as the write alone, run as its connection's role: the
 *  role may `SELECT` what it adds (the whole table for an upsert's `xmax` before Postgres 18), and row level security
 *  doesn't filter it, unless the write has a `RETURNING` of its own, filtered the same. */
function widens(plan: WritePlan, session: ConnectionSession, facts: Facts): boolean {
  const role = session.role()
  const access = role === null ? undefined : facts.access.get(role)?.tables.get(plan.table.id)
  if (!access) return false
  const readable = access.readable === 'table' || (access.readable === 'columns' && !plan.images.includes('inserted'))
  return readable && (!access.rowSecurity || plan.hadReturning)
}

/** What `plan`, one statement, did to its session once it succeeded. */
function eventsOf(plan: Plan): SessionEvent[] {
  const events: SessionEvent[] = []
  const { role, settings } = sessionChangeOf(plan)
  if (role) events.push({ kind: 'role', change: role })
  if (settings) events.push({ kind: 'settings', change: settings })
  if (plan.kind === 'transaction') events.push({ kind: 'transaction', plan })
  if (plan.kind === 'unknownWrite' && plan.schemaChange) events.push({ kind: 'schema' })
  if (plan.kind === 'tempDropped') events.push({ kind: 'tempDropped' })
  return events
}

function apply(event: SessionEvent, session: ConnectionSession, owner: SessionOwner): void {
  switch (event.kind) {
    case 'transaction':
      return transition(session, event.plan)
    case 'role':
      return session.roleChanged(event.change)
    case 'settings':
      return session.settingsChanged(event.change)
    case 'schema':
      owner.forgetSchema()
      return session.schemaChanged()
    case 'tempDropped':
      // Set up again before the connection's next statement.
      session.changeLog = undefined
      return
  }
}

function transition(session: ConnectionSession, plan: TransactionPlan): void {
  switch (plan.action) {
    case 'begin':
      return session.begin()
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
      return plan.schemaChange ? [SCHEMA_CHANGE] : unknownChanges(plan.tables)
    case 'write':
      return unknownChanges(ofRows(tablesChangedBy([[plan.table.id, undefined]], catalog)))
    case 'logged':
      return unknownChanges(plan.also)
    case 'read':
    case 'transaction':
    case 'session':
    case 'none':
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
  return plansOf(plan).flatMap((p) =>
    p.kind === 'logged' || p.kind === 'unknownWrite' ? unknownChanges(p.tables) : [],
  )
}

/** Changes to any row of each of `tables`: of the tables the transaction locked, once known, for `'unnamed'`. */
function unknownChanges(tables: ChangedTables): Change[] {
  if (tables === 'unnamed') return [UNNAMED]
  if (tables === 'all') return [{ table: '*', kind: 'unknown' }]
  return [...tables].map((table) => ({ table, kind: 'unknown' }))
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
    case 'tempDropped':
    case 'several':
    case 'logged':
      return {}
  }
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

/** Whether a statement only reads or writes rows, so that those after it mean the same without it: it changes no
 *  schema, role or `search_path`. */
function readsOrWritesRows(plan: Plan): boolean {
  if (changesPath(withSessionSet(plan, []))) return false
  return plan.kind === 'read' || plan.kind === 'write' || (plan.kind === 'unknownWrite' && !plan.schemaChange)
}
