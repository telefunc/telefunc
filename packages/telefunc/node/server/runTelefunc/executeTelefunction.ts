export { executeTelefunction, assertTelefunctionResult }

import { formatTelefuncId, type TelefuncId } from '../../../shared/TelefuncId.js'
import { Abort } from '../Abort.js'
import { restoreContext } from '../context/context.js'
import type { Context } from '../context/context.js'
import { createRequestContext } from '../context/requestContext.js'
import type { Telefunction } from '../types.js'
import { assertUsage } from '../../../utils/assert.js'
import { isPromise } from '../../../utils/isPromise.js'
import { isAsyncGenerator } from '../../../utils/isAsyncGenerator.js'
import { validateTelefunctionError } from './validateTelefunctionError.js'
import { getShieldWrapper } from '../shield.js'
import type { ConfigResolved } from '../serverConfig.js'

async function executeTelefunction(runContext: {
  telefunction: Telefunction
  telefunctionName: string
  telefuncFilePath?: string
  telefunctionArgs: unknown[]
  context: Context
  requestContext: ReturnType<typeof createRequestContext>
  request: Request
  requestExtensions: Record<string, Record<string, unknown>>
  serverConfig: ConfigResolved
}) {
  const { telefunction, telefunctionArgs, requestExtensions } = runContext
  const { extensions } = runContext.serverConfig

  /** Restore unified context before executing `fn`. */
  const withContext = <T>(fn: () => T): T => restoreContext(runContext.context, fn)

  let telefunctionReturn: unknown
  let telefunctionTopLevelError: unknown
  let telefunctionHasErrored = false
  let telefunctionAborted = false
  const onTopLevelError = (err: unknown) => {
    validateTelefunctionError(err, runContext)
    if (err instanceof Abort) {
      telefunctionAborted = true
      telefunctionReturn = err.abortValue
      runContext.requestContext.responseAbort.abort(err.abortValue)
    } else {
      telefunctionHasErrored = true
      telefunctionTopLevelError = err
    }
  }

  const wrapper = getShieldWrapper(telefunction)
  let resultSync: unknown
  try {
    // A shield() already validated the arguments: its handler runs without validating them again
    const handler = wrapper?.handler ?? telefunction
    resultSync = withContext(() => handler.apply(null, telefunctionArgs))
  } catch (err: unknown) {
    onTopLevelError(err)
  }

  if (!telefunctionHasErrored && !telefunctionAborted) {
    // The telefunction that shield() returns is async, whatever its handler returns
    if (!wrapper) assertTelefunctionResult(resultSync, runContext)
    if (wrapper || isPromise(resultSync)) {
      try {
        telefunctionReturn = await resultSync
      } catch (err: unknown) {
        onTopLevelError(err)
      }
    } else {
      telefunctionReturn = resultSync
    }
  }

  if (!telefunctionHasErrored && !telefunctionAborted) {
    for (const ext of extensions) {
      if (ext.hooks?.onTelefunctionResult && requestExtensions[ext.name]) {
        const data = requestExtensions[ext.name]!
        telefunctionReturn = await withContext(() =>
          ext.hooks!.onTelefunctionResult!({ result: telefunctionReturn, data }),
        )
      }
    }
  }

  return { telefunctionReturn, telefunctionAborted, telefunctionHasErrored, telefunctionTopLevelError }
}

function assertTelefunctionResult(result: unknown, id: TelefuncId): void {
  assertUsage(
    isPromise(result) || isAsyncGenerator(result),
    `The telefunction ${formatTelefuncId(id)} did not return a promise or async generator. A telefunction should always be defined as \`async function\` or \`async function*\`.`,
  )
}
