export { CallAbort }

import type { TelefuncId } from '../../shared/TelefuncId.js'
import type { AbortError } from '../../shared/Abort.js'
import { noop } from '../../utils/noop.js'
import { makeAbortError, throwAbortError } from './errors.js'

/** A call's abort: its controller, the link from the caller's signal, and what keeps that link while the call lives. */
class CallAbort {
  readonly controller = new AbortController()
  /** The call itself is one, till `release()`. */
  private holds = 1

  constructor(
    readonly id: TelefuncId,
    private readonly external?: AbortSignal,
  ) {
    if (external?.aborted) this.controller.abort()
    else external?.addEventListener('abort', this.abort, { once: true })
  }

  get signal(): AbortSignal {
    return this.controller.signal
  }

  readonly abort = (): void => {
    this.controller.abort()
  }

  /** Keeps the caller's signal linked till the returned function runs. */
  hold(): () => void {
    this.holds++
    let released = false
    return () => {
      if (released) return
      released = true
      this.release()
    }
  }

  release(): void {
    if (--this.holds === 0) this.external?.removeEventListener('abort', this.abort)
  }

  /** Calls `listener` with the call's abort error: now if the call is aborted, else once it aborts. Returns its removal. */
  onAbort(listener: (error: AbortError) => void): () => void {
    const { id, signal } = this
    // The listener keeps the call's id alone: a signal that outlives the call keeps nothing the call was passed.
    const onAbort = () => listener(makeAbortError(undefined, id))
    if (signal.aborted) {
      onAbort()
      return noop
    }
    signal.addEventListener('abort', onAbort, { once: true })
    return () => signal.removeEventListener('abort', onAbort)
  }

  /** `value`, or the call's abort error if the call aborts first. */
  async race<T>(value: T | PromiseLike<T>): Promise<T> {
    let forgetAbort = noop
    const aborted = new Promise<never>((_, reject) => {
      forgetAbort = this.onAbort(reject)
    })
    try {
      return await Promise.race([aborted, value])
    } finally {
      forgetAbort()
    }
  }

  /** Fails the call as `makeHttpRequest()` fails one its abort cut. */
  async rejectCall(): Promise<never> {
    throwAbortError(this.id.telefunctionName, this.id.telefuncFilePath, undefined)
  }
}
