export { plannedToSend }

import { runFollowUps } from '../engine/followUps.js'
import type { Statement } from '../engine/liveDatabase.js'

/** A statement of the app's on an async Postgres driver (pg, postgres.js, PGlite), planned by `plan()` until it is one
 *  to send: `joined` when an identical read running gave its result instead. A statement asking its connection's role
 *  asks it through `rows` first, then is planned again. */
async function plannedToSend(
  plan: () => Statement,
  rows: (text: string, values: unknown[]) => Promise<(string | null)[][]>,
): Promise<{ kind: 'joined'; result: unknown } | { kind: 'send'; statement: Statement }> {
  let statement = plan()
  while (statement.joined) {
    const joined = await statement.joined
    if (joined) return { kind: 'joined', result: joined.result }
    // The read it joined failed: it runs on its own.
    statement = plan()
  }
  if (!statement.asks) return { kind: 'send', statement }
  await runFollowUps([statement.asks], rows)
  return { kind: 'send', statement: plan() }
}
