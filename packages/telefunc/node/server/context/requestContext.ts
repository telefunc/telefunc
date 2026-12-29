export { createRequestContext }
export { REQUEST_CONTEXT }
export type { RequestContext, ResponseAbortSource }

import { Abort } from '../Abort.js'
import type { AbortError } from '../Abort.js'
import { handleCallbackBug } from '../runTelefunc/validateTelefunctionError.js'
import { isPromise } from '../../../utils/isPromise.js'
import { createDeferred } from '../../../utils/createDeferred.js'
import { assert } from '../../../utils/assert.js'
import { restoreContext } from './context.js'

const REQUEST_CONTEXT: unique symbol = Symbol.for('telefunc.requestContext')

type ResponseAbortSource = {
  /** Abort the whole telefunc response with Abort semantics. Fires exactly once. */
  abort: (abortValue?: unknown) => void
  /** Register a callback fired when the response aborts. Fires exactly once. */
  onAbort: (cb: (abortError: AbortError) => void) => void
  /** Promise rejected with the Abort error once the response aborts. */
  errorPromise: Promise<never>
}

/** Internal per-request state. */
type RequestContext = {
  /** The current Web Request for this telefunc execution. */
  request: Request
  /** The POST request's AbortSignal. */
  abortSignal: AbortSignal
  /** AbortSignal that fires when all channels, streams, and pumps are done (same timing as onClose). */
  signal: AbortSignal
  /** Response-wide abort source used by returned values and response transports. */
  responseAbort: ResponseAbortSource
  /** Fires once the call answers with a status other than 200; at once if it already has. */
  onCallFailed: (cb: () => void) => void
  /** @internal Called by `runTelefunc` once the call answered with a status other than 200. */
  markCallFailed: () => void
  /** Register a callback that fires when the request lifecycle ends for any reason
   *  (response sent, stream complete, or client disconnect). Fires exactly once. */
  onClose: (cb: () => void) => void
  /** Settles once the rest of the call's upload is read off: set as the request closes, where the call has an upload. */
  uploadOver: Promise<void> | undefined
  /** Releases the call's own hold once it has answered. */
  markComplete: () => void
  /** Take a hold (a channel, a stream pump, an inline body) and return its one-shot release.
   *  onClose callbacks fire once no hold is left. */
  trackPending: () => () => void
}

/** Create a RequestContext and wire the abort signal to the call's own hold. */
function createRequestContext(request: Request): RequestContext {
  const closeCallbacks: Array<() => void> = []
  let closed = false
  let closeController: AbortController | undefined

  const fireClose = () => {
    if (closed) return
    closed = true
    // `signal` listeners never run in the context of the request that closes this one.
    restoreContext(null, () => closeController?.abort())
    for (const cb of closeCallbacks) invokeCloseCallback(cb)
    closeCallbacks.length = 0
  }

  const failedCallbacks: Array<() => void> = []
  let failed = false
  const fireFailed = () => {
    failed = true
    for (const cb of failedCallbacks) {
      try {
        cb()
      } catch {}
    }
    failedCallbacks.length = 0
  }

  const abortSignal = request.signal
  // The call holds the request until it answers or its client leaves (`watched`: its leaving releases the call's hold).
  // Streams and channels can hold it longer.
  let pendingCount = 1
  let call: 'held' | 'watched' | 'released' = 'held'

  const releasePending = () => {
    if (--pendingCount === 0) fireClose()
  }
  const releaseCall = () => {
    if (call === 'released') return
    if (call === 'watched') abortSignal.removeEventListener('abort', releaseCall)
    call = 'released'
    releasePending()
  }
  const watchClient = () => {
    if (call !== 'held') return
    if (abortSignal.aborted) {
      releaseCall()
      return
    }
    abortSignal.addEventListener('abort', releaseCall, { once: true })
    call = 'watched'
  }

  const responseAbort = createResponseAbortSource(releaseCall)

  const ctx: RequestContext = {
    request,
    abortSignal,
    get signal() {
      if (!closeController) {
        closeController = new AbortController()
        if (closed) closeController.abort()
        else watchClient()
      }
      return closeController.signal
    },
    responseAbort,
    onCallFailed(cb) {
      if (failed) {
        cb()
        return
      }
      failedCallbacks.push(cb)
    },
    markCallFailed: fireFailed,
    onClose(cb) {
      watchClient()
      if (closed) {
        invokeCloseCallback(cb)
        return
      }
      closeCallbacks.push(cb)
    },
    uploadOver: undefined,
    markComplete: releaseCall,
    trackPending() {
      watchClient()
      pendingCount++
      let released = false
      return () => {
        assert(!released)
        released = true
        releasePending()
      }
    },
  }

  return ctx
}

function createResponseAbortSource(releaseCallHold: () => void): ResponseAbortSource {
  const abortCallbacks: Array<(abortError: AbortError) => void> = []
  let abortError: AbortError | null = null
  const error = createDeferred<never>()
  error.promise.catch(() => {})

  return {
    abort(abortValue) {
      if (abortError !== null) return
      abortError = Abort(abortValue)
      error.reject(abortError)
      for (const cb of abortCallbacks) {
        try {
          cb(abortError)
        } catch {
          // Internal abort callbacks are silently swallowed
        }
      }
      abortCallbacks.length = 0
      releaseCallHold()
    },
    onAbort(cb) {
      if (abortError !== null) {
        cb(abortError)
        return
      }
      abortCallbacks.push(cb)
    },
    errorPromise: error.promise,
  }
}

function invokeCloseCallback(cb: () => void): void {
  try {
    const result = cb()
    if (isPromise(result)) result.catch(handleCallbackBug)
  } catch (err) {
    handleCallbackBug(err)
  }
}
