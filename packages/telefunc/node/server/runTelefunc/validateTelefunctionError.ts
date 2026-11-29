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
import { serializeAbortReason } from '../../../wire-protocol/channel/channel.js'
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
    if (err instanceof Abort) {
      // A reason JSON can't hold goes to none of the response's values: the bug frame reports it.
      const { value, refusal } = serializeAbortReason(err.abortValue)
      responseAbort.abort(value)
      if (refusal === null) return encodeStreamError({ type: 'abort', abortValue: value })
      err = refusal.error
    }
  } catch (usageOrEncodingErr) {
    // A non-object or a bare `Abort` thrown, or a value that serializes alone but not inside the frame (a `toJSON(key)`
    // that depends on its key): the mistake is what's reported, and the page gets a bug.
    err = usageOrEncodingErr
  }
  handleTelefunctionBug(err)
  return encodeStreamError({ type: 'bug' })
}
