export { throwAbortError, throwIfAborted, abortable, makeAbortError, throwBugError, makeBugError }

import { settledOrAborted } from '../../utils/settledOrAborted.js'
import { formatTelefuncId, type TelefuncId } from '../../shared/TelefuncId.js'
import { createAbortError } from '../../shared/Abort.js'
import { callOnAbortListeners } from './onAbort.js'
import { STATUS_BODY_INTERNAL_SERVER_ERROR } from '../../shared/constants.js'

function makeAbortError(abortValue: unknown, messageOrContext?: string | TelefuncId) {
  return createAbortError(abortValue, getAbortMessage(messageOrContext))
}

function throwAbortError(telefunctionName: string, telefuncFilePath: string | undefined, abortValue: unknown): never {
  const err = makeAbortError(abortValue, { telefunctionName, telefuncFilePath })
  callOnAbortListeners(err)
  throw err
}

/** Where a call resumes after an `await`: an abort in between ends it there, before it starts anything more. */
function throwIfAborted(call: TelefuncId & { abort: { signal: AbortSignal } }) {
  if (call.abort.signal.aborted) throwAbortError(call.telefunctionName, call.telefuncFilePath, undefined)
}

/** Waits for what `start()` returns unless the call is aborted: an abort rejects at once, and an aborted call starts
 *  nothing. */
async function abortable<T>(
  call: TelefuncId & { abort: { signal: AbortSignal } },
  start: () => Promise<T>,
): Promise<T> {
  throwIfAborted(call)
  const started = start()
  await settledOrAborted(started, call.abort.signal)
  throwIfAborted(call)
  return started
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
