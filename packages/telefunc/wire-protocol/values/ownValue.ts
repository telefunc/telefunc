export { ownValue }
export type { ValueLifetime }

import type { AbortError } from '../../shared/Abort.js'
import type { GcRegistry } from '../../utils/GcRegistry.js'
import type { CallAbort } from '../../client/remoteTelefunctionCall/CallAbort.js'

/** How a value ends. The GC registry keeps its `close` till the value is collected: it mustn't keep the value. */
type ValueLifetime = {
  close: () => Promise<void> | void
  abort: (abortError: AbortError) => void
  /** Takes what runs once the value ends on its own. */
  onEnd?: (callback: () => void) => void
}

/** Closes `value` once the app lets it go, and aborts it once its call aborts, at once if it did; forgets both once it
 *  ends on its own. */
function ownValue(value: object, lifetime: ValueLifetime, owner: { abort: CallAbort; gcRegistry: GcRegistry }): void {
  const { close, abort, onEnd } = lifetime
  const forgetAbort = owner.abort.onAbort(abort)
  const forgetGc = owner.gcRegistry.register(value, () => {
    forgetAbort()
    return close()
  })
  // Forgotten at its end, as the value may keep what its owner returned, which keeps the value.
  onEnd?.(() => {
    forgetGc()
    forgetAbort()
  })
}
