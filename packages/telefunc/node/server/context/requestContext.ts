export { RequestContext }
export { REQUEST_CONTEXT }
export type { ResponseAbortSource }

import { createDeferred, type Deferred } from '../../../utils/createDeferred.js'
import type { TelefunctionAnswer } from '../runTelefunc/executeTelefunction.js'
import type { ValueLifetime } from '../../../wire-protocol/values/ownValue.js'
import { Abort } from '../Abort.js'
import type { AbortError } from '../Abort.js'
import { handleCallbackBug } from '../runTelefunc/validateTelefunctionError.js'
import { isPromise } from '../../../utils/isPromise.js'
import { assert } from '../../../utils/assert.js'
import { restoreContext } from './context.js'

const REQUEST_CONTEXT: unique symbol = Symbol.for('telefunc.requestContext')

/** Internal per-request state. */
class RequestContext {
  /** The POST request's AbortSignal. */
  readonly abortSignal: AbortSignal
  /** Response-wide abort source used by returned values and response transports. */
  readonly responseAbort = new ResponseAbortSource(this)
  /** Settles once the rest of the call's upload is read off: set as the request closes, where the call has an upload. */
  uploadOver: Promise<void> | undefined
  private readonly closeCallbacks: (() => void)[] = []
  private closed = false
  private closing: Deferred<void> | undefined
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
  ) {
    this.abortSignal = request.signal
  }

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

  abort(value?: unknown): void {
    if (this.closed || this.closing) return
    this.responseAbort.abort(value)
  }

  close(): Promise<void> {
    if (this.closing) return this.closing.promise
    if (this.closed) return Promise.resolve()
    this.closing = createDeferred()
    if (this.call === 'released') this.closing.resolve(this.responseAbort.close())
    return this.closing.promise
  }

  /** Releases the call's own hold once it has answered. */
  markComplete(): void {
    if (this.call === 'released') return
    if (this.call === 'watched') this.abortSignal.removeEventListener('abort', this.onClientGone)
    this.call = 'released'
    // A close requested inside the telefunction waits for its values to be registered.
    this.closing?.resolve(this.responseAbort.close())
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
  private readonly values: ValueLifetime[] = []
  private abortError: AbortError | null = null
  /** An abort can answer the call while the telefunction is still running. */
  answer: Deferred<TelefunctionAnswer> | undefined

  constructor(private readonly requestContext: RequestContext) {}

  get aborted(): boolean {
    return this.abortError !== null
  }

  async close(): Promise<void> {
    const closed = new Promise<void>((resolve) => this.requestContext.onClose(resolve))
    await Promise.all(this.values.map(async (value) => value.close()))
    await closed
  }

  /** Abort the whole telefunc response with Abort semantics. Fires exactly once. */
  abort(abortValue?: unknown): void {
    if (this.abortError !== null) return
    const abortError = Abort(abortValue)
    this.abortError = abortError
    this.answer?.resolve({ telefunctionReturn: abortValue, telefunctionAborted: true })
    this.answer = undefined
    for (const value of this.values) {
      try {
        value.abort(abortError)
      } catch {
        // Internal abort callbacks are silently swallowed
      }
    }
    this.values.length = 0
    this.requestContext.markComplete()
  }

  track(value: ValueLifetime): void {
    if (this.abortError !== null) {
      value.abort(this.abortError)
      return
    }
    this.values.push(value)
  }

  /** Promise rejected with the Abort error once the response aborts. */
  get errorPromise(): Promise<never> {
    const error = new Promise<never>((_, reject) => this.track({ abort: reject, close() {} }))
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
