export { runSteps, STEP }

import { assert } from '../../../util/assert.js'
import { inOneTransaction } from '../beforeCommit.js'
import type { Query, Reserved } from './postgresJs.js'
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
    query.resolve(results)
  } catch (err) {
    query.reject(err as Error)
  } finally {
    reserved?.release()
  }
}
