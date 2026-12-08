export { CallAbort }

import type { TelefuncId } from '../../shared/TelefuncId.js'
import { throwAbortError } from './errors.js'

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

  /** Fails the call as `makeHttpRequest()` fails one its abort cut. */
  async rejectCall(): Promise<never> {
    throwAbortError(this.id.telefunctionName, this.id.telefuncFilePath, undefined)
  }
}
