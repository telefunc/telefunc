export { ownValue }
export type { ValueLifetime, ValueOwner }

import type { AbortError } from '../../shared/Abort.js'
import type { GcRegistry } from '../../utils/GcRegistry.js'
import type { CallAbort } from '../../client/remoteTelefunctionCall/CallAbort.js'
import type { CloseHandler } from '../../client/close.js'

/** How a live value ends. Kept by the GC registry till the value is collected, so it must not keep the value. */
type ValueLifetime = {
  close: () => Promise<void> | void
  abort: (abortError: AbortError) => void
  /** Calls `callback` once the value ends on its own. */
  onEnd?: (callback: () => void) => void
}
type ValueOwner = { abort: CallAbort; gcRegistry: GcRegistry }

/** Ends `value` once the app drops it or aborts its call, and forgets both once it ends on its own. Returns its close. */
function ownValue(value: object, lifetime: ValueLifetime, owner: ValueOwner): CloseHandler {
  const forgetGc = owner.gcRegistry.register(value, lifetime.close)
  // After the GC entry: an aborted call fires at once, and forgets it.
  const forgetAbort = owner.abort.onAbort((error) => {
    forgetGc()
    lifetime.abort(error)
  })
  const forget = () => {
    forgetGc()
    forgetAbort()
  }
  lifetime.onEnd?.(forget)
  return () => {
    forget()
    return lifetime.close()
  }
}
