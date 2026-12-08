export { validateTelefunctionError }
export { handleTelefunctionBug, handleCallbackBug }
export { streamErrorFrame }

import type { TelefuncId } from '../../../shared/TelefuncId.js'
import { Abort } from '../Abort.js'
import { assertUsage } from '../../../utils/assert.js'
import { isObject } from '../../../utils/isObject.js'
import { toError } from '../../../utils/toError.js'
import { callBugListeners } from './onBug.js'
import { handleError } from './handleError.js'
import { isPeerDisconnect } from './isPeerGone.js'
import { encodeStreamError } from '../../../wire-protocol/values/streamError.js'
import type { ResponseAbortSource } from '../context/requestContext.js'

function validateTelefunctionError(err: unknown, telefuncId: TelefuncId): void {
  assertUsage(
    err !== Abort,
    `Missing parentheses \`()\` in \`throw Abort\` (it should be \`throw Abort()\`) at telefunction ${telefuncId.telefunctionName}() (${telefuncId.telefuncFilePath}).`,
  )
  assertUsage(
    isObject(err),
    `The telefunction ${telefuncId.telefunctionName}() (${telefuncId.telefuncFilePath}) threw a non-object error: \`${err}\`. Make sure the telefunction does \`throw new Error(${err})\` instead.`,
  )
}

function handleTelefunctionBug(err: unknown): void {
  if (isPeerDisconnect(err)) return
  callBugListeners(err)
  handleError(err)
}

/** Reports what a user's callback threw or rejected with, which may be no `Error`. */
function handleCallbackBug(err: unknown): void {
  handleTelefunctionBug(toError(err))
}

/** The error frame that tells a page what a telefunction's stream threw: its `Abort()` where JSON holds the value,
 *  which also ends the response's other values, else a bug, reported here. */
function streamErrorFrame(
  err: unknown,
  telefuncId: TelefuncId,
  responseAbort: ResponseAbortSource,
): Uint8Array<ArrayBuffer> {
  try {
    validateTelefunctionError(err, telefuncId)
  } catch (usageErr) {
    // A non-object or a bare `Abort` thrown: the mistake is what's reported, and the page gets a bug.
    err = usageErr
  }
  if (err instanceof Abort) {
    try {
      const frame = encodeStreamError({ type: 'abort', abortValue: err.abortValue })
      responseAbort.abort(err.abortValue)
      return frame
    } catch (encodingErr) {
      // A reason JSON can't hold goes to none of the response's values: the bug frame reports it.
      responseAbort.abort()
      err = encodingErr
    }
  }
  handleTelefunctionBug(err)
  return encodeStreamError({ type: 'bug' })
}
