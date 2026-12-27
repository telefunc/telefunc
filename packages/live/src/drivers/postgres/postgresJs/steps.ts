export { runSteps, STEP }

import { assert } from '../../../util/assert.js'
import { inOneTransaction } from '../beforeCommit.js'
import { closedConnection } from '../errors.js'
import type { Query, Reserved, Result } from './postgresJs.js'
import { throwIfCancelled } from './query.js'
import type { Target } from './target.js'

/** A statement of a text of several, run in its turn (`runSteps()`). */
const STEP = Symbol('step')

/** A text of several statements, run one by one (`inOneTransaction()`) on one connection: one reserved from the pool
 *  when it's shared. */
async function runSteps(query: Query, steps: string[], { live, sql, connection, shared }: Target): Promise<void> {
  let reserved: Reserved | undefined
  let running: Query | undefined
  query.cancel = async () => {
    query.cancelled = true
    await running?.cancel()
  }
  try {
    if (shared) reserved = await sql.reserve()
    const on = reserved ?? sql
    const target = reserved ?? connection
    assert(target)
    throwIfCancelled(query)
    // Stopped between two statements, a transaction of the app's would keep the first ones.
    const stoppable = !live.session(target).isOpen()
    const results = await inOneTransaction(live, target, steps, async (step) => {
      if (stoppable && step !== 'ROLLBACK') throwIfCancelled(query)
      const sent = on.unsafe(step)
      Object.defineProperty(sent, STEP, { value: true })
      running = sent
      try {
        return await sent
      } finally {
        running = undefined
      }
    })
    // On postgres.js 4, one result for each statement.
    if (query.built === undefined) query.resolve(asOneText(results))
    else query.resolve(results)
  } catch (err) {
    if (closedConnection(err)) reserved = undefined
    query.reject(err as Error)
  } finally {
    reserved?.release()
  }
}

/** The results of a text's statements as postgres.js 3 gives them: a new result for each statement with rows after
 *  another; one without rows sets its command and count on the result before it. A captured write's result keeps an
 *  empty list of columns once its hidden ones are taken. */
function asOneText(results: Result[]): Result {
  const [first, ...rest] = results
  assert(first)
  const merged = [first]
  let last = first
  for (const result of rest) {
    if (result.columns?.length) {
      merged.push(result)
      last = result
    } else Object.assign(last, { command: result.command, count: result.count })
  }
  if (merged.length === 1) return first
  return merged as Result
}
