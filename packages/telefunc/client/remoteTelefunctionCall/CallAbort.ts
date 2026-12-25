export { CallAbort }

import type { TelefuncId } from '../../shared/TelefuncId.js'
import type { AbortError } from '../../shared/Abort.js'
import { makeAbortError, throwAbortError } from './errors.js'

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

  /** `value`, unless the call aborts first: it then fails as `rejectCall()` does. */
  async race<T>(value: T | PromiseLike<T>): Promise<T> {
    let forgetAbort = () => {}
    const aborted = new Promise<never>((_, reject) => {
      forgetAbort = this.onAbort(reject)
    })
    try {
      const result = await Promise.race([aborted, value])
      if (!this.signal.aborted) return result
    } catch (err) {
      if (!this.signal.aborted) throw err
    } finally {
      forgetAbort()
    }
    return await this.rejectCall()
  }

  /** Fails the call as `makeHttpRequest()` fails one its abort cut. */
  async rejectCall(): Promise<never> {
    throwAbortError(this.id.telefunctionName, this.id.telefuncFilePath, undefined)
  }
}
