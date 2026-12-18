export { CallAbort }

import type { TelefuncId } from '../../shared/TelefuncId.js'
import { AbortError } from '../../shared/Abort.js'
import { makeAbortError, throwAbortError } from './errors.js'
import { callOnAbortListeners } from './onAbort.js'

/** A call's abort: by the caller's `signal`, or by `abort(call)`. */
class CallAbort {
  readonly controller = new AbortController()

  constructor(
    readonly id: TelefuncId,
    signal: AbortSignal | undefined,
  ) {
    if (signal?.aborted) this.controller.abort()
    else signal?.addEventListener('abort', () => this.controller.abort(), { once: true })
  }

  get signal(): AbortSignal {
    return this.controller.signal
  }

  /** Calls `listener` with the call's Abort error once the call aborts, now if it did. Returns its removal. */
  onAbort(listener: (abortError: AbortError) => void): () => void {
    const { id, signal } = this
    // The listener keeps the call's id alone: a signal that outlives the call keeps nothing the call was passed.
    const onAbort = () => listener(makeAbortError(undefined, id))
    if (signal.aborted) {
      onAbort()
      return () => {}
    }
    signal.addEventListener('abort', onAbort, { once: true })
    return () => signal.removeEventListener('abort', onAbort)
  }

  /** `value`, or the call's Abort error if the call aborts first. */
  async race<T>(value: T | PromiseLike<T>): Promise<T> {
    let forgetAbort = () => {}
    const aborted = new Promise<never>((_, reject) => {
      forgetAbort = this.onAbort(reject)
    })
    try {
      return await Promise.race([aborted, value])
    } finally {
      forgetAbort()
    }
  }

  /** `value`, or the call's Abort error if the call aborts first, which the app's `onAbort()` listeners get as for an
   *  abort that cuts the call's request. */
  async raceCall<T>(value: T | PromiseLike<T>): Promise<T> {
    try {
      return await this.race(value)
    } catch (err) {
      if (err instanceof AbortError) callOnAbortListeners(err)
      throw err
    }
  }

  /** Throws the call's Abort error if the call aborted. */
  throwIfAborted(): void {
    if (this.signal.aborted) throwAbortError(this.id.telefunctionName, this.id.telefuncFilePath, undefined)
  }

  /** Fails the call as `makeHttpRequest()` fails one its abort cut. */
  async rejectCall(): Promise<never> {
    throwAbortError(this.id.telefunctionName, this.id.telefuncFilePath, undefined)
  }
}
