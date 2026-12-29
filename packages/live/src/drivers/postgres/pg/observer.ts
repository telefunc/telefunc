export { observe }
export type { Observer }

import { createDeferred } from 'telefunc/__internal'
import type { Submittable } from './pg.js'

/** How the client is done with a submittable, as its handlers tell: `failed` when it failed, `ready` once the client
 *  is ready for the next query (after `failed` when it failed); `done` settles at either. */
type Observer = { done: Promise<void>; failed?: (err: Error) => void; ready?: () => void }

/** Observes `submittable`, through its handlers, wrapped once. */
function observe(submittable: Submittable): Observer {
  const { handleReadyForQuery, handleError } = submittable
  const { promise: done, resolve: settle } = createDeferred()
  const observer: Observer = { done }
  submittable.handleError = (err, connection) => {
    observer.failed?.(err)
    settle()
    handleError?.call(submittable, err, connection)
  }
  submittable.handleReadyForQuery = (connection) => {
    observer.ready?.()
    settle()
    handleReadyForQuery?.call(submittable, connection)
  }
  return observer
}
