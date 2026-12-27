export { Recorder, AS_SENT }

import type { Change, Rows } from '../core/vocabulary.js'
import type { ConnectionSession } from './connection.js'
import type { Engine } from './engine.js'
import { plansOf, type Plan } from './plan.js'
import { applyPlan, changesOf } from './planEffects.js'
import { withRelatives } from './relatives.js'
import type { Loaded, Schema } from './schema.js'
import type { AppStatement } from './statement.js'

/** What a statement nothing was added to gives the caller: its rows as they come. */
const AS_SENT = { hiddenColumns: 0, returnsRows: true }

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

  /** A statement planned with `loaded` failed: on Postgres, its transaction rolls back; on SQLite, it did what the
   *  statements `kept` do (`keptPlans()`). */
  failed(session: ConnectionSession, kept: Plan[], loaded: Loaded): void {
    if (this.engine.failureAbortsTransaction) session.failed()
    else for (const plan of kept) this.succeeded(session, plan, loaded)
  }

  /** A statement sent as `text`, giving the caller its rows; `done` records what it did, and `kept` what it did when it
   *  failed. */
  sent(
    session: ConnectionSession,
    text: string,
    { done, kept = [] }: { done?: (rows: Rows | undefined) => void; kept?: Plan[] },
  ): AppStatement {
    const loaded = this.schema.loaded()
    return {
      text,
      ...AS_SENT,
      succeeded: (rows) => {
        done?.(rows)
        return []
      },
      failed: () => {
        this.failed(session, kept, loaded)
        return []
      },
    }
  }
}
