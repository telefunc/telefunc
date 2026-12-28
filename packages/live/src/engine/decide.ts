export { decide, ofUnknownSchema }
export type { Decision, Facts }

import type { RoleAccess } from '../core/catalog.js'
import type { ConnectionSession } from './connection.js'
import type { LiveQuery } from './liveQuery.js'
import type { ChangedTables, Plan, ReadPlan, UnknownWritePlan, WritePlan } from './plan.js'
import { changesSchema, sessionChangeOf, unloggedChanges } from './planEffects.js'

/** What `decide()` knows besides the statement's plan and its connection's session. */
type Facts = {
  /** The statement may be sent rewritten: its writes captured row by row, its reads bounded by their result. */
  rewrite: boolean
  /** The `.live()` query it runs in. */
  live: LiveQuery | undefined
  /** Postgres: a connection's role, and the tables its transaction locked, can be asked (`Engine.session`). */
  asksSession: boolean
  /** SQLite: each connection logs the rows its statements change (`Engine.openChangeLog()`). */
  logged: boolean
  /** What the connection's role sees of the tables; `undefined` when that, or its role, isn't known. */
  access: RoleAccess | undefined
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

/** How to send a statement planned as `plan` on a connection whose session is `session`. */
function decide(plan: Plan, session: ConnectionSession, facts: Facts): Decision {
  switch (plan.kind) {
    case 'read':
      return decideRead(plan, facts)
    case 'write':
      // Sent as written, a write changes its table as a whole.
      if (facts.rewrite && widens(plan, facts)) return { kind: 'widenedWrite', plan }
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
    case 'temporaryTable':
    case 'tempDropped':
    case 'several':
    case 'logged':
      return asWritten(plan, session, facts)
  }
}

/** `plan` for a transaction that may see another schema than the one it was planned with: what it reads isn't known, nor
 *  what it writes, which the transaction's locks name (Postgres). `readsMayWrite`: by the functions they call. */
function ofUnknownSchema(plan: Plan, { readsMayWrite }: { readsMayWrite: boolean }): Plan {
  switch (plan.kind) {
    case 'read': {
      let tables: ChangedTables = new Set<string>()
      if (readsMayWrite) tables = 'unnamed'
      return { ...sessionChangeOf(plan), kind: 'unknownWrite', tables, schemaChange: false, unread: true }
    }
    case 'write':
      return { kind: 'unknownWrite', tables: 'unnamed', schemaChange: false }
    case 'unknownWrite':
      if (plan.schemaChange) return plan
      return { ...plan, tables: 'unnamed' }
    case 'several':
      return { ...plan, plans: plan.plans.map((each) => ofUnknownSchema(each, { readsMayWrite })) }
    case 'transaction':
    case 'session':
    case 'none':
    case 'temporaryTable':
    case 'tempDropped':
    case 'logged':
      return plan
  }
}

/** A read's hidden columns, and the query of its state, read columns of the tables of its aliases besides those the app
 *  reads: sent only when its connection's role may read every column of them (Postgres), which a `.live()` query asks
 *  first when unknown. */
function decideRead(plan: ReadPlan, facts: Facts): Decision {
  const bare = { kind: 'read', plan: { ...plan, liveText: undefined }, asksRole: false } as const
  if (!facts.rewrite || !plan.liveText) return bare
  if (!facts.asksSession) return { kind: 'read', plan, asksRole: false }
  const { access } = facts
  if (!access) return { ...bare, asksRole: facts.live !== undefined }
  const readable = plan.shape.aliases.every((alias) => access.tables.get(alias.table.id)?.readable !== undefined)
  if (!readable) return bare
  return { kind: 'read', plan, asksRole: false }
}

function asWritten(plan: Plan, session: ConnectionSession, facts: Facts): Decision {
  // On a connection with a change log, a write reads the rows logged since the last ones read, whether it succeeded
  // or failed. Not read, it changed what it may have changed.
  const readsLog = facts.logged && (unloggedChanges(plan).length > 0 || changesSchema(plan))
  // The role, and what it sees unless known: one round trip.
  const asksRole = facts.asksSession && facts.rewrite && plan.kind === 'write' && session.role() === null
  return { kind: 'asWritten', plan, readsLog, asksRole }
}

/** Whether `plan`'s widened `RETURNING` gives the same answer as the write alone, run as its connection's role: the
 *  role may `SELECT` what it adds (the whole table for an upsert's `xmax`), and row level security
 *  doesn't filter it, unless the write has a `RETURNING` of its own, filtered the same. */
function widens(plan: WritePlan, facts: Facts): boolean {
  const access = facts.access?.tables.get(plan.table.id)
  if (!access) return false
  const readable = access.readable === 'table' || (access.readable === 'columns' && !plan.images.includes('inserted'))
  return readable && (!access.rowSecurity || plan.hadReturning)
}
