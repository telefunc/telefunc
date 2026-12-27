export { answered, plannedToSend, sendUpToDate }

import type { Rows } from '../../core/vocabulary.js'
import { runFollowUps } from '../../engine/followUps.js'
import type { AppStatement } from '../../engine/statement.js'
import { failedOutdated } from './errors.js'

/** A statement of the app's on an async Postgres driver (pg, postgres.js, PGlite), planned by `plan()` until it is one
 *  to send: `joined` when an identical read running gave its result instead. A statement asking its connection's role
 *  asks it through `rows` first, once, then is planned again. `ensureReady()` loads the schema before each plan: a
 *  statement of another connection may have changed it while this one waited. */
async function plannedToSend(
  plan: () => AppStatement,
  rows: (text: string, values: unknown[]) => Promise<Rows>,
  ensureReady: () => Promise<void>,
): Promise<{ kind: 'joined'; result: unknown } | { kind: 'send'; statement: AppStatement }> {
  let askedRole = false
  for (;;) {
    await ensureReady()
    const statement = plan()
    if (statement.sharing?.kind === 'joined') {
      const joined = await statement.sharing.joined
      if (joined) return { kind: 'joined', result: joined.result }
      // The read it joined failed: it runs on its own.
      continue
    }
    // Still unknown once asked, the role isn't asked again: the statement is sent as planned without it.
    if (askedRole || statement.first?.kind !== 'asks') return { kind: 'send', statement }
    askedRole = true
    await runFollowUps([statement.first.query], rows)
  }
}

/** What `run` gives, which plans a statement of the app's and sends it, telling `sending` first: run once more, on the
 *  schema loaded again, when the database didn't know a name ours added. */
async function sendUpToDate<T>(run: (sending: (statement: AppStatement) => void) => Promise<T>): Promise<T> {
  let sent: AppStatement | undefined
  const sending = (statement: AppStatement) => void (sent = statement)
  try {
    return await run(sending)
  } catch (err) {
    if (!sent || !failedOutdated(err, sent)) throw err
  }
  return await run(sending)
}

/** Gives `result` to the identical reads waiting for `statement`'s, if they do (`AppStatement.sharing`). */
function answered<R>(statement: AppStatement, result: R, copy: (result: R) => R | undefined): void {
  if (statement.sharing?.kind === 'leads') statement.sharing.answered(result, copy)
}
