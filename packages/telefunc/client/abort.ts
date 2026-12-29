export { abort, setAbortController }

import { assertUsage } from '../utils/assert.js'
import { hasNothingToClose } from './close.js'

const ABORT_CONTROLLER = Symbol.for('telefuncAbort')

type TelefuncCall = object | Function

type WithAbortController = { [ABORT_CONTROLLER]?: AbortController }

function setAbortController(call: TelefuncCall, controller: AbortController): void {
  const p = call as WithAbortController
  p[ABORT_CONTROLLER] = controller
}

function getAbortController(call: TelefuncCall): AbortController | undefined {
  const p = call as WithAbortController
  return p[ABORT_CONTROLLER]
}

/** Immediately abort a telefunc call.
 *
 *  Aborts the underlying request. Rejects with an `Abort` error;
 *  for streaming results mid-stream, the next read rejects instead.
 *
 *
 *  ```ts
 *  import { abort } from 'telefunc/client'
 *  const call = onSlowTelefunc()
 *  abort(call)
 *  ```
 */
function abort(call: TelefuncCall): void {
  const controller = getAbortController(call)
  assertUsage(controller || hasNothingToClose(call), '`abort()`: the argument is not a pending telefunc call')
  controller?.abort()
}
