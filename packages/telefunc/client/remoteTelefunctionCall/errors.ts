export { throwAbortError, makeAbortError, abortOnSignal, throwBugError, makeBugError }

import { createAbortError, type AbortError } from '../../shared/Abort.js'
import { callOnAbortListeners } from './onAbort.js'
import { STATUS_BODY_INTERNAL_SERVER_ERROR } from '../../shared/constants.js'

function makeAbortError(
  abortValue: unknown,
  messageOrContext?: string | { telefunctionName: string; telefuncFilePath: string },
) {
  return createAbortError(abortValue, getAbortMessage(messageOrContext))
}

function throwAbortError(telefunctionName: string, telefuncFilePath: string, abortValue: unknown): never {
  const err = makeAbortError(abortValue, { telefunctionName, telefuncFilePath })
  callOnAbortListeners(err)
  throw err
}

/** Calls `abort` with the call's Abort error once `signal` aborts, till the returned function is called. The listener
 *  holds the call's name and file alone: a signal that outlives the call keeps nothing the call was passed. */
function abortOnSignal(
  signal: AbortSignal,
  abort: (abortError: AbortError) => void,
  { telefunctionName, telefuncFilePath }: { telefunctionName: string; telefuncFilePath: string },
): () => void {
  const onAbort = () => abort(makeAbortError(undefined, { telefunctionName, telefuncFilePath }))
  signal.addEventListener('abort', onAbort, { once: true })
  return () => signal.removeEventListener('abort', onAbort)
}

function getAbortMessage(messageOrContext?: string | { telefunctionName: string; telefuncFilePath: string }) {
  if (!messageOrContext) return undefined
  if (typeof messageOrContext === 'string') return messageOrContext
  return `Aborted telefunction call ${messageOrContext.telefunctionName}() (${messageOrContext.telefuncFilePath}).`
}

function makeBugError(errMsg = `${STATUS_BODY_INTERNAL_SERVER_ERROR} — see server logs`): Error {
  return new Error(errMsg)
}

function throwBugError(errMsg?: string): never {
  throw makeBugError(errMsg)
}
