export { Recorder, AS_SENT }

import type { Change, Rows } from '../core/vocabulary.js'
import type { ConnectionSession } from './connection.js'
import type { Engine } from './engine.js'
import { plansOf, type Plan } from './plan.js'
import { applyPlan, changesOf, changesSession, holdsTransitions, keptPlans } from './planEffects.js'
import { withRelatives } from './relatives.js'
import type { Loaded, Schema } from './schema.js'
import type { AppStatement, Failure } from './statement.js'

/** What a statement nothing was added to gives the caller: its rows as they come. */
const AS_SENT = { hiddenColumns: 0, returnsRows: true }

/** Whether the text planned as `plan` may have done something that stays when it failed on Postgres: it's a procedure
 *  that commits, run outside a transaction, or it holds transaction statements. */
function mayKeep(plan: Plan, session: ConnectionSession): boolean {
  if (plan.kind === 'unknownWrite' && plan.commits) return !session.isOpen() || session.hasFailed()
  return holdsTransitions(plan)
}

function isCommit(plan: Plan): boolean {
  return plan.kind === 'transaction' && plan.action === 'commit'
}

/** Records on a connection's session what its statements did, once they ended. */
class Recorder {
  private readonly engine: Engine
  private readonly schema: Schema

  constructor(engine: Engine, schema: Schema) {
    this.engine = engine
    this.schema = schema
  }

  /** `plan`'s statements succeeded, planned with `loaded`. */
  succeeded(session: ConnectionSession, plan: Plan, loaded: Loaded): void {
    for (const each of plansOf(plan)) {
      applyPlan(each, session)
      this.changed(session, changesOf(each, loaded.catalog), loaded)
    }
  }

  /** A statement planned with `loaded` changed the rows `changes` tell. */
  changed(session: ConnectionSession, changes: Change[], { catalog, generation }: Loaded): void {
    session.record(withRelatives(changes, catalog), generation)
  }

  /** A read failed: refused on Postgres, its transaction is aborted. */
  readFailed(session: ConnectionSession, how: Failure): void {
    if (how === 'refused' && this.engine.failureAbortsTransaction) session.failed()
  }

  /** The text planned as `plan` with `loaded` failed. Refused, some of what it did may stay all the same: on SQLite,
   *  what `keptPlans()` tells; on Postgres, what a `COMMIT` or a savepoint inside it kept. */
  failed(session: ConnectionSession, plan: Plan, loaded: Loaded, how: Failure): void {
    if (how === 'unsent') return
    if (how === 'unanswered' && !session.hasFailed()) this.succeeded(session, plan, loaded)
    else if (!this.engine.failureAbortsTransaction)
      for (const kept of keptPlans(plan)) this.succeeded(session, kept, loaded)
    else if (how === 'refused' && !mayKeep(plan, session)) session.failed()
    else this.mayHaveRun(session, plan, loaded, how)
  }

  /** The text planned as `plan` failed on Postgres after doing some of what it does, or in a transaction that failed
   *  before: which part isn't told. */
  private mayHaveRun(session: ConnectionSession, plan: Plan, { catalog, generation }: Loaded, how: Failure): void {
    const plans = plansOf(plan)
    const changes = plans.flatMap((each) => changesOf(each, catalog))
    session.failedMidway({
      changes: withRelatives(changes, catalog),
      generation,
      committed: how === 'unanswered' || !holdsTransitions(plan) || plans.some(isCommit),
      setsSession: plans.some(changesSession),
    })
  }

  /** A statement sent as `text`, giving the caller its rows; `done` records what it did. `plan`: of a write. */
  sent(
    session: ConnectionSession,
    text: string,
    { plan, done }: { plan?: Plan; done?: (rows: Rows | undefined) => void },
  ): AppStatement {
    const loaded = this.schema.loaded()
    return {
      text,
      ...AS_SENT,
      succeeded: (rows) => {
        done?.(rows)
        return []
      },
      failed: (how) => {
        if (plan) this.failed(session, plan, loaded, how)
        else this.readFailed(session, how)
        return []
      },
    }
  }
}
