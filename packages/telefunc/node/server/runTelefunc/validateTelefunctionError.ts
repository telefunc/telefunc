export { validateTelefunctionError }
export { handleTelefunctionBug, handleCallbackBug }

import type { TelefuncId } from '../../../shared/TelefuncId.js'
import { Abort } from '../Abort.js'
import { assertUsage } from '../../../utils/assert.js'
import { isObject } from '../../../utils/isObject.js'
import { callBugListeners } from './onBug.js'
import { describeValue, handleError } from './handleError.js'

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

/** Reports what a user's callback threw or rejected with, which may be no `Error`, nor convert to a string. */
function handleCallbackBug(err: unknown): void {
  handleTelefunctionBug(err instanceof Error ? err : new Error(describeValue(err)))
}
