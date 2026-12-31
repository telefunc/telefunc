export { BackendError, NotRunError, unansweredWrite }
export type { BackendErrorCode }

import { markErrorClass } from '../../shared/markErrorClass.js'

/** What went wrong with the store, the same for every backend:
 *  - `'unreachable'`: the connection to it failed or closed, or its reply didn't come in
 *    time. It works again once the store is reachable.
 *  - `'unavailable'`: it can't serve this now, and a later call may succeed (loading its
 *    data, busy, out of memory, a replica, replicas behind, a failover); the message
 *    says what it needs if the state lasts.
 *  - `'denied'`: it refuses until an operator changes it (its permissions,
 *    credentials or commands).
 *  - `'failed'`: it failed otherwise; the message says what to change. */
type BackendErrorCode = 'unreachable' | 'unavailable' | 'denied' | 'failed'

/** A Broadcast or Room call the backend's store failed. `instanceof BackendError` holds
 *  for one made by another copy of Telefunc too. */
class BackendError extends Error {
  readonly code: BackendErrorCode

  constructor({ code, message }: { code: BackendErrorCode; message: string }) {
    super(message)
    this.name = 'BackendError'
    this.code = code
  }
}
markErrorClass(BackendError, 'BackendError')

function unansweredWrite(kind: 'call' | 'message', code: BackendErrorCode, message: string): BackendError {
  let warning = 'The call may have taken effect: check before you repeat it.'
  if (kind === 'message') warning = 'The message may have been sent: sending it again can deliver it twice.'
  return new BackendError({ code, message: `${message} ${warning}` })
}

// The store didn't run the call, so it can go again.
class NotRunError extends BackendError {}
markErrorClass(NotRunError, 'NotRunError')
