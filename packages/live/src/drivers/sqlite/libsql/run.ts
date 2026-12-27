export { readyThrough, runOn, sendAsWritten, sent }

import { readsFirst, runFollowUps, sendOrFail, settleUnavailable } from '../../../engine/followUps.js'
import type { LiveDatabase } from '../../../engine/liveDatabase.js'
import { assert } from '../../../util/assert.js'
import type { AppStatement } from '../../../engine/statement.js'
import type { InStatement, ResultSet } from './api.js'
import { answerOf, arraysThrough, type Answer } from './results.js'
import { ownOf, type Planned } from './statement.js'

/** How to load what capturing needs, through `execute` on `connection`. */
function readyThrough(live: LiveDatabase, connection: object, execute: (statement: InStatement) => Promise<ResultSet>) {
  return () => live.ready(connection, arraysThrough(execute))
}

/** Runs `planned` on one connection, with the queries of ours it needs on either side: `send` sends the app's
 *  statement, `execute` ours. */
async function runOn(
  planned: Planned,
  send: (statement: InStatement) => Promise<ResultSet>,
  execute: (statement: InStatement) => Promise<ResultSet>,
): Promise<ResultSet> {
  const { statement } = planned
  const first = readsFirst(statement)
  if (first) await runFollowUps([first], arraysThrough(execute))
  const result = await sendOrFail(statement, () => sent(planned, send, execute))
  await runFollowUps(statement.succeeded(result.hiddenRows), arraysThrough(execute))
  return result.answer
}

/** Sends `planned` through `send`, then asks what it answers through `execute`. */
async function sent(
  planned: Planned,
  send: (statement: InStatement) => Promise<ResultSet>,
  execute: (statement: InStatement) => Promise<ResultSet> = send,
): Promise<Answer> {
  const [own, ...infos] = ownOf(planned)
  assert(own)
  const results = [await send(own)]
  for (const info of infos) results.push(await execute(info))
  return answerOf(planned, results)
}

async function sendAsWritten(statement: AppStatement, send: () => Promise<void>): Promise<void> {
  await sendOrFail(statement, send)
  settleUnavailable(statement.succeeded([]))
}
