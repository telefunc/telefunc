export { RequestContext }
export { REQUEST_CONTEXT }
export type { ResponseAbortSource }

import { Abort } from '../Abort.js'
import type { AbortError } from '../Abort.js'
import { handleCallbackBug } from '../runTelefunc/validateTelefunctionError.js'
import { isPromise } from '../../../utils/isPromise.js'
import { assert } from '../../../utils/assert.js'
import { restoreContext } from './context.js'

const REQUEST_CONTEXT: unique symbol = Symbol.for('telefunc.requestContext')

/** Internal per-request state. */
class RequestContext {
  /** Response-wide abort source used by returned values and response transports. */
  readonly responseAbort = new ResponseAbortSource(this)
  /** Settles once the rest of the call's upload is read off: set as the request closes, where the call has an upload. */
  uploadOver: Promise<void> | undefined
  private readonly closeCallbacks: (() => void)[] = []
  private closed = false
  private closeController: AbortController | undefined
  private readonly failedCallbacks: (() => void)[] = []
  private failed = false
  /** The call holds the request until it answers or its client leaves (`watched`: its leaving releases the call's
   *  hold). Streams and channels can hold it longer. */
  private pendingCount = 1
  private call: 'held' | 'watched' | 'released' = 'held'
  private readonly onClientGone = () => this.markComplete()

  constructor(
    /** The current Web Request for this telefunc execution. */
    readonly request: Request,
    /** The POST request's AbortSignal, or the `signal` of the telefunction whose returned function runs. */
    readonly abortSignal = request.signal,
  ) {}

  /** AbortSignal that fires when all channels, streams, and pumps are done (same timing as onClose). */
  get signal(): AbortSignal {
    if (!this.closeController) {
      this.closeController = new AbortController()
      if (this.closed) this.closeController.abort()
      else this.watchClient()
    }
    return this.closeController.signal
  }

  /** Fires once the call answers with a status other than 200; at once if it already has. */
  onCallFailed(cb: () => void): void {
    if (this.failed) {
      cb()
      return
    }
    this.failedCallbacks.push(cb)
  }

  /** @internal Called by `runTelefunc` once the call answered with a status other than 200. */
  markCallFailed(): void {
    this.failed = true
    for (const cb of this.failedCallbacks) {
      try {
        cb()
      } catch {}
    }
    this.failedCallbacks.length = 0
  }

  /** Register a callback that fires when the request lifecycle ends for any reason
   *  (response sent, stream complete, or client disconnect). Fires exactly once. */
  onClose(cb: () => void): void {
    this.watchClient()
    if (this.closed) {
      invokeCloseCallback(cb)
      return
    }
    this.closeCallbacks.push(cb)
  }

  /** Releases the call's own hold once it has answered. */
  markComplete(): void {
    if (this.call === 'released') return
    if (this.call === 'watched') this.abortSignal.removeEventListener('abort', this.onClientGone)
    this.call = 'released'
    this.releasePending()
  }

  /** Take a hold (a channel, a stream pump, an inline body) and return its one-shot release.
   *  onClose callbacks fire once no hold is left. */
  trackPending(): () => void {
    this.watchClient()
    this.pendingCount++
    let released = false
    return () => {
      assert(!released)
      released = true
      this.releasePending()
    }
  }

  private watchClient(): void {
    if (this.call !== 'held') return
    if (this.abortSignal.aborted) {
      this.markComplete()
      return
    }
    this.abortSignal.addEventListener('abort', this.onClientGone, { once: true })
    this.call = 'watched'
  }

  private releasePending(): void {
    if (--this.pendingCount === 0) this.fireClose()
  }

  private fireClose(): void {
    if (this.closed) return
    this.closed = true
    const { closeController } = this
    // `signal` listeners never run in the context of the request that closes this one.
    if (closeController) restoreContext(null, () => closeController.abort())
    for (const cb of this.closeCallbacks) invokeCloseCallback(cb)
    this.closeCallbacks.length = 0
  }
}

class ResponseAbortSource {
  private readonly callbacks: ((abortError: AbortError) => void)[] = []
  private abortError: AbortError | null = null

  constructor(private readonly requestContext: RequestContext) {}

  /** Abort the whole telefunc response with Abort semantics. Fires exactly once. */
  abort(abortValue?: unknown): void {
    if (this.abortError !== null) return
    const abortError = Abort(abortValue)
    this.abortError = abortError
    for (const cb of this.callbacks) {
      try {
        cb(abortError)
      } catch {
        // Internal abort callbacks are silently swallowed
      }
    }
    this.callbacks.length = 0
    this.requestContext.markComplete()
  }

  /** Register a callback fired when the response aborts. Fires exactly once. */
  onAbort(cb: (abortError: AbortError) => void): void {
    if (this.abortError !== null) {
      cb(this.abortError)
      return
    }
    this.callbacks.push(cb)
  }

  /** Promise rejected with the Abort error once the response aborts. */
  get errorPromise(): Promise<never> {
    const error = new Promise<never>((_, reject) => this.onAbort(reject))
    error.catch(() => {})
    return error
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
