export { validateTelefunctionError }
export { handleTelefunctionBug, handleCallbackBug }
export { streamErrorOf }

import type { TelefuncId } from '../../../shared/TelefuncId.js'
import { Abort } from '../Abort.js'
import { assertUsage } from '../../../utils/assert.js'
import { isObject } from '../../../utils/isObject.js'
import { toError } from '../../../utils/toError.js'
import { callBugListeners } from './onBug.js'
import { handleError } from './handleError.js'
import { stringifyValue } from '../../../wire-protocol/channel/channel.js'
import type { StreamErrorPayload } from '../../../wire-protocol/values/streamError.js'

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

/** What a page is told of what a telefunction's stream threw: its `Abort()` where JSON holds the value, else a bug,
 *  reported here. */
function streamErrorOf(err: unknown, telefuncId: TelefuncId): StreamErrorPayload {
  try {
    validateTelefunctionError(err, telefuncId)
  } catch (usageErr) {
    // A non-object or a bare `Abort` thrown: the mistake is what's reported, and the page gets a bug.
    err = usageErr
  }
  if (err instanceof Abort) {
    try {
      // The rule for every abort reason, which refuses bytes JSON would turn into an object.
      stringifyValue(err.abortValue, 'abort')
      return { type: 'abort', abortValue: err.abortValue }
    } catch (serializationErr) {
      err = serializationErr
    }
  }
  handleTelefunctionBug(err)
  return { type: 'bug' }
}
