export { throwAbortError, makeAbortError, throwBugError, makeBugError, makeShieldError }

import { formatTelefuncId, type TelefuncId } from '../../shared/TelefuncId.js'
import { createAbortError } from '../../shared/Abort.js'
import { callOnAbortListeners } from './onAbort.js'
import { STATUS_BODY_INTERNAL_SERVER_ERROR, STATUS_BODY_SHIELD_VALIDATION_ERROR } from '../../shared/constants.js'
import { type ShieldIssue, ShieldValidationError } from '../../shared/ShieldValidationError.js'

function makeAbortError(abortValue: unknown, messageOrContext?: string | TelefuncId) {
  return createAbortError(abortValue, getAbortMessage(messageOrContext))
}

function throwAbortError(telefunctionName: string, telefuncFilePath: string | undefined, abortValue: unknown): never {
  const err = makeAbortError(abortValue, { telefunctionName, telefuncFilePath })
  callOnAbortListeners(err)
  throw err
}

function getAbortMessage(messageOrContext?: string | TelefuncId) {
  if (!messageOrContext) return undefined
  if (typeof messageOrContext === 'string') return messageOrContext
  return `Aborted telefunction call ${formatTelefuncId(messageOrContext)}.`
}

function makeBugError(errMsg = `${STATUS_BODY_INTERNAL_SERVER_ERROR} — see server logs`): Error {
  return new Error(errMsg)
}

function throwBugError(errMsg?: string): never {
  throw makeBugError(errMsg)
}

function makeShieldError(issues: ShieldIssue[]): ShieldValidationError {
  const message = `${STATUS_BODY_SHIELD_VALIDATION_ERROR} — see server logs (if enabled: https://telefunc.com/log)`
  return new ShieldValidationError(message, issues)
}
