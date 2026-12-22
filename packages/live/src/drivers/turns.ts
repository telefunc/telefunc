export { Turns }

import { createDeferred } from 'telefunc/__internal'
import type { AppStatement } from '../engine/liveDatabase.js'

/** The calls on each connection, in order: a call starts once the one before it on its connection ended, so that its
 *  statement is planned as the database runs it, after those before it changed the session (a `SET ROLE`). After a
 *  read that changes nothing of its session (`AppStatement.effect`), the next call may start once that read was
 *  queued on the connection, without waiting for its rows. */
class Turns {
  private readonly last = new WeakMap<object, Promise<void>>()

  /** `call` passes each statement it queued on the connection to `planned`. */
  async take<T>(connection: object, call: (planned: (statement: AppStatement) => void) => Promise<T>): Promise<T> {
    // Before the first `await`: a call taken next on this connection waits for this one.
    const { promise: nextMayStart, resolve: next } = createDeferred()
    const previous = this.last.get(connection)
    this.last.set(connection, nextMayStart)
    try {
      await previous
      return await call((statement) => {
        if (statement.effect?.kind === 'read' && statement.effect.keepsSession) next()
      })
    } finally {
      next()
    }
  }
}
