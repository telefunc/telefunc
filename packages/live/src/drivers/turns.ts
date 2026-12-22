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
  take<T>(connection: object, call: (planned: (statement: AppStatement) => void) => Promise<T>): Promise<T> {
    const { promise: nextMayStart, resolve: next } = createDeferred()
    const previous = this.last.get(connection) ?? Promise.resolve()
    this.last.set(connection, nextMayStart)
    const result = previous.then(() =>
      call((statement) => {
        if (statement.effect?.kind === 'read' && statement.effect.keepsSession) next()
      }),
    )
    result.then(
      () => next(),
      () => next(),
    )
    return result
  }
}
