export { captureD1 }

import { sendOrFail, settleUnavailable } from '../../../engine/followUps.js'
import type { LiveDatabase } from '../../../engine/liveDatabase.js'
import { currentQuery } from '../../../engine/liveQuery.js'
import { assertUsage } from '../../../util/assert.js'
import { failureOf } from '../errors.js'
import type { D1 } from './api.js'
import { arraysThrough, CapturedSession } from './session.js'

/** Captures every statement of a D1 database. D1 runs each statement, and each `batch()`, as a transaction of its
 *  own, whichever request sends it: the database is the connection. */
function captureD1(db: D1, live: LiveDatabase): void {
  const exec = db.exec.bind(db)
  const withSession = db.withSession?.bind(db)
  const arrays = arraysThrough(db.prepare.bind(db))
  const ready = () => live.ready(db, arrays)

  new CapturedSession(db, db, live, ready).capture()
  db.exec = async (text) => {
    await ready()
    // Several statements, possibly: run as written, and count every write as a change to its whole table.
    const statement = live.statementFor(db, text, [], { rewrite: false })
    const result = await sendOrFail(statement, () => exec(text), failureOf)
    settleUnavailable(statement.succeeded([]))
    return result
  }
  if (!withSession) return
  db.withSession = (...args) => {
    const session = withSession(...args)
    const readySession = async () => {
      assertUsage(
        args[0] === 'first-primary' || !currentQuery(),
        "`.live()` can't read through this D1 session: it may read a copy of the database that doesn't have the latest write yet. Read live data through env.DB, or env.DB.withSession('first-primary').",
      )
      await ready()
    }
    new CapturedSession(session, db, live, readySession).capture()
    return session
  }
}
