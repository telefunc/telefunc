export { CallAbort }

import type { TelefuncId } from '../../shared/TelefuncId.js'
import type { AbortError } from '../../shared/Abort.js'
import { makeAbortError, throwAbortError } from './errors.js'

/** A call's abort: by the caller's `signal`, or by `abort(call)`. */
class CallAbort {
  readonly controller = new AbortController()
  // The call itself, then each value still listening for its abort.
  private remaining = 1
  private readonly forward = () => this.controller.abort()

  constructor(
    readonly id: TelefuncId,
    private readonly parent: AbortSignal | undefined,
  ) {
    if (parent?.aborted) this.controller.abort()
    else parent?.addEventListener('abort', this.forward, { once: true })
  }

  release(): void {
    if (--this.remaining === 0) this.parent?.removeEventListener('abort', this.forward)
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
    this.remaining++
    let listening = true
    return () => {
      if (!listening) return
      listening = false
      signal.removeEventListener('abort', onAbort)
      this.release()
    }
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
