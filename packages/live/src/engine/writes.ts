export { Writes }

import type { Cascade } from '../core/effects.js'
import type { Rows } from '../core/vocabulary.js'
import { assert } from '../util/assert.js'
import { named, type ConnectionSession } from './connection.js'
import type { Decision } from './decide.js'
import type { Engine } from './engine.js'
import type { Hosts } from './hosts.js'
import type { Plan, PositionalWrite, UnknownWritePlan, WritePlan } from './plan.js'
import { applyPlan, changesOf, unloggedChanges } from './planEffects.js'
import { AS_SENT, type Recorder } from './recorder.js'
import type { Loaded, Schema } from './schema.js'
import type { AppStatement, FollowUp, Positional, Statement } from './statement.js'
import { cascadesFirst, changesOfWrite, withColumns } from './writeChanges.js'

/** How each statement but a live read is sent, so that what it changed is known. */
class Writes {
  private readonly engine: Engine
  private readonly schema: Schema
  private readonly hosts: Hosts
  private readonly recorder: Recorder

  constructor(engine: Engine, schema: Schema, hosts: Hosts, recorder: Recorder) {
    this.engine = engine
    this.schema = schema
    this.hosts = hosts
    this.recorder = recorder
  }

  /** A statement sent as written, with the queries of ours it needs after it: the change log's rows, and what its
   *  connection's role sees unless known. */
  asWritten(
    session: ConnectionSession,
    text: string,
    { plan, readsLog, asksRole }: Decision & { kind: 'asWritten' },
  ): AppStatement {
    const loaded = this.schema.loaded()
    const logRead = (): FollowUp[] => (readsLog ? [this.logRead(session, plan, loaded)] : [])
    return {
      text,
      ...AS_SENT,
      succeeded: () => {
        this.recorder.succeeded(session, plan, loaded)
        // Once a transaction ended, its connection may be another caller's.
        if (plan.kind === 'transaction') return logRead()
        return [...logRead(), ...this.schema.accessToLearn(session)]
      },
      failed: (how) => {
        this.recorder.failed(session, plan, loaded, how)
        return logRead()
      },
      ...(readsLog && { effect: { kind: 'loggedWrite' } }),
      ...(asksRole && { first: { kind: 'asks', query: this.schema.roleQuery(session) } }),
    }
  }

  /** A query of ours reading the rows the connection's change log holds since the last ones read (SQLite). */
  private logRead(session: ConnectionSession, plan: Plan, loaded: Loaded): FollowUp {
    const log = this.engine.changeLog
    assert(log)
    const after = session.changeLog?.upTo ?? 0
    return {
      text: log.read,
      values: [after],
      done: (rows) => {
        const logged = rows && log.changesOf(rows, after, loaded.catalog)
        this.recorder.changed(session, logged ?? unloggedChanges(plan), loaded)
        // Unless the write changed the schema: the log is set up again, from the count then.
        const last = rows?.at(-1)
        if (last && session.changeLog?.generation === this.schema.generation) session.changeLog.upTo = Number(last[5])
      },
    }
  }

  /** A `COMMIT`: when its transaction changed tables the catalog can't name, queries of ours name them first. `chain`:
   *  the next transaction starts once it succeeds (a `COMMIT AND CHAIN` that fails ends without one). */
  commit(session: ConnectionSession, text: string, chain: boolean): AppStatement {
    let locked: string[] | undefined
    const namesTables = this.engine.session !== undefined && session.hasUnnamed()
    const committed = () => {
      if (locked) session.name(locked)
      session.commit(chain)
    }
    return {
      text,
      ...AS_SENT,
      ...(namesTables && {
        beforeCommit: { queries: this.namingQueries((tables) => (locked = tables)), ownTransaction: false },
      }),
      succeeded: (_, command) => {
        if (command === 'ROLLBACK') session.rollback(chain)
        else committed()
        return []
      },
      // On Postgres, the transaction is over: rolled back. SQLite keeps it open (a deferred foreign key failed).
      failed: (how) => {
        if (how === 'unanswered') committed()
        else if (this.engine.failureAbortsTransaction) session.rollback()
        return []
      },
    }
  }

  /** A statement outside a transaction that may change tables the catalog can't name: it runs in a transaction of
   *  ours, whose locks name them. */
  inOwnTransaction(session: ConnectionSession, text: string, plan: UnknownWritePlan): AppStatement {
    const loaded = this.schema.loaded()
    let locked: string[] | undefined
    const done = () => {
      applyPlan(plan, session)
      const changes = changesOf(plan, loaded.catalog)
      this.recorder.changed(session, locked ? named(changes, locked) : changes, loaded)
    }
    return {
      ...this.recorder.sent(session, text, { plan, done }),
      beforeCommit: { queries: this.namingQueries((tables) => (locked = tables)), ownTransaction: true },
    }
  }

  /** Queries naming the tables a transaction changed (`AppStatement.beforeCommit`), which `done` gets. */
  private namingQueries(done: (tables: string[]) => void): FollowUp[] {
    const { immediate, locked } = this.schema.sessionQueries()
    return [
      // Its deferred triggers fire now: the tables they write are locked before the locks are read.
      { text: immediate, values: [], done: () => {} },
      { text: locked, values: [], done: (rows) => rows && done(rows.map(lockedTable)) },
    ]
  }

  /** `plan`, sent with images of the rows it writes, and the rows it will write as they are before it when the driver
   *  sends `readsFirst`; a delete with the rows of the cascades a live read here reads (`WritePlan.cascades`). */
  widened(session: ConnectionSession, plan: WritePlan, values: readonly unknown[]): AppStatement {
    const loaded = this.schema.loaded()
    const cascades = plan.cascades ? this.cascadesRead(plan.cascades.of, session) : []
    const inReturning = plan.cascades?.at === undefined ? [] : cascades
    let before: Rows | undefined
    let cascaded: unknown[][][] | undefined
    const done = (rows: Rows | undefined) => {
      // An array of images for each row deleted, in the columns past the write's own images.
      if (rows && inReturning.length > 0)
        cascaded = inReturning.map((_, i) => rows.flatMap((row) => JSON.parse(row[plan.images.length + i] ?? '[]')))
      const read = { before, cascaded: cascaded && { of: cascades, rows: cascaded } }
      this.recorder.changed(session, changesOfWrite(plan, loaded.catalog, rows, read), loaded)
    }
    const sent = {
      ...this.recorder.sent(session, withColumns(plan, inReturning), { plan, done }),
      hiddenColumns: plan.images.length + inReturning.length,
      ...(plan.params && { values: plan.params.map((i) => values[i]) }),
      returnsRows: plan.hadReturning,
    }
    const { readsFirst, positional, undoneByFailure = false } = plan
    let first: FollowUp | undefined
    if (readsFirst) first = { ...bind(readsFirst, values), done: (rows) => void (before = rows) }
    else if (cascades.length > inReturning.length)
      first = cascadesFirst(cascades, values, (images) => (cascaded = images))
    if (!first) return sent
    return {
      ...sent,
      first: {
        kind: 'reads',
        query: first,
        ...(positional && { positional: () => bound(positional(), values) }),
        undoneByFailure,
      },
    }
  }

  /** Of `cascades`, those to read: a live read here reads their table or one past it, and the connection's role reads
   *  their rows unfiltered, as the cascades before them, which they're read through. */
  private cascadesRead(cascades: Cascade[], session: ConnectionSession): Cascade[] {
    const access = this.schema.accessOf(session)
    const { router } = this.hosts.current()
    return cascades.flatMap((cascade) => {
      const seen = access?.tables.get(cascade.table.id)
      if (!seen?.readable || seen.rowSecurity || !cascade.reach.some((table) => router.watches(table))) return []
      return [cascade, ...this.cascadesRead(cascade.next, session)]
    })
  }
}

/** The table a row of `Engine.session.locked` names. */
function lockedTable([table]: (string | null)[]): string {
  assert(typeof table === 'string')
  return table
}

/** `positional` with the app's `values` its texts take. */
function bound(positional: PositionalWrite | undefined, values: readonly unknown[]): Positional | undefined {
  if (!positional) return undefined
  const { keys, names } = positional
  return { ...bind(positional, values), keys, ...(names && { names: bind(names, values) }) }
}

function bind({ text, params }: { text: string; params: number[] }, values: readonly unknown[]): Statement {
  return { text, values: params.map((i) => values[i]) }
}
