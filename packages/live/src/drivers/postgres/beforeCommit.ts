export { sendWithBeforeCommit, runInOrder, inOneTransaction, closedConnection }

import type { Rows } from '../../core/vocabulary.js'
import type { LiveDatabase } from '../../engine/liveDatabase.js'
import type { AppStatement, FollowUp } from '../../engine/statement.js'

/**
 * Sends `statement` with the queries of ours its commit needs (`AppStatement.beforeCommit`), one after the other on its
 * connection, which the caller doesn't use until this returns: `send` sends the statement, `sendOurs` one of ours. Gives
 * the statement's result; when one fails, rolls the transaction back and throws its error.
 */
async function sendWithBeforeCommit<R>(
  statement: Pick<AppStatement, 'beforeCommit'>,
  send: () => Promise<R>,
  sendOurs: (text: string) => Promise<Rows>,
): Promise<R> {
  if (!statement.beforeCommit) return send()
  const { queries, ownTransaction } = statement.beforeCommit
  if (!ownTransaction) {
    await rollingBackOnFailure(() => runInOrder(queries, sendOurs), sendOurs)
    return send()
  }
  await sendOurs('BEGIN')
  const result = await rollingBackOnFailure(async () => {
    const result = await send()
    await runInOrder(queries, sendOurs)
    return result
  }, sendOurs)
  await sendOurs('COMMIT')
  return result
}

/** Sends the statements of a text of several (`LiveDatabase.split()`) one by one through `send`, which
 *  captures each as on its own: in a transaction of ours unless `connection` is in one, as Postgres runs the text in
 *  one. Gives each statement's result; when one fails, rolls ours back and throws its error. */
async function inOneTransaction<R>(
  live: LiveDatabase,
  connection: object,
  steps: string[],
  send: (step: string) => Promise<R>,
): Promise<R[]> {
  const own = !live.session(connection).isOpen()
  const results: R[] = []
  try {
    if (own) await send('BEGIN')
    for (const step of steps) results.push(await send(step))
    if (own) await send('COMMIT')
  } catch (err) {
    if (own && !closedConnection(err)) await rollBack(send)
    throw err
  }
  return results
}

/** Runs `queries` one after the other through `sendOurs`; throws the first error. */
async function runInOrder(queries: FollowUp[], sendOurs: (text: string) => Promise<Rows>): Promise<void> {
  for (const query of queries) query.done(await sendOurs(query.text))
}

async function rollingBackOnFailure<T>(run: () => Promise<T>, sendOurs: (text: string) => Promise<Rows>): Promise<T> {
  try {
    return await run()
  } catch (err) {
    if (!closedConnection(err)) await rollBack(sendOurs)
    throw err
  }
}

/** Tries twice: a cancel may arrive once the statement it was for has ended, and stops the first `ROLLBACK`. */
async function rollBack(send: (text: string) => Promise<unknown>): Promise<void> {
  try {
    await send('ROLLBACK')
  } catch (err) {
    if (!closedConnection(err)) await send('ROLLBACK').catch(() => {})
  }
}

/** Whether a statement failed as its connection closed, which ended the transaction: postgres.js 3 crashes on one sent
 *  after. */
function closedConnection(err: unknown): boolean {
  if (typeof err !== 'object' || err === null) return false
  const { severity, code, syscall } = err as { severity?: unknown; code?: unknown; syscall?: unknown }
  return severity === 'FATAL' || syscall !== undefined || (typeof code === 'string' && code.startsWith('CONNECTION_'))
}
