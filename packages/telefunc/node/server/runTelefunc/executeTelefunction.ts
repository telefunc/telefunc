export { executeTelefunction, assertTelefunctionResult }

import { formatTelefuncId, type TelefuncId } from '../../../shared/TelefuncId.js'
import { Abort } from '../Abort.js'
import { restoreContext } from '../context/context.js'
import type { Context } from '../context/context.js'
import type { RequestContext } from '../context/requestContext.js'
import { assertUsage } from '../../../utils/assert.js'
import { isPromise } from '../../../utils/isPromise.js'
import { isAsyncGenerator } from '../../../utils/isAsyncGenerator.js'
import { serializeTelefunctionResult } from './serializeTelefunctionResult.js'
import type { StreamTransport } from '../../../wire-protocol/constants.js'
import { handleTelefunctionBug, validateTelefunctionError } from './validateTelefunctionError.js'
import type { ConfigResolved } from '../serverConfig.js'

type Call = {
  handler: Function
  telefunctionName: string
  telefuncFilePath?: string
  telefunctionArgs: unknown[]
  context: Context
  requestContext: RequestContext
  streamTransport: StreamTransport
  useNodeStream: boolean
  requestExtensions: Record<string, Record<string, unknown>>
  serverConfig: ConfigResolved
}

async function executeTelefunction(call: Call) {
  const { responseAbort } = call.requestContext
  const running = run(call)
  try {
    const telefunctionReturn = await Promise.race([running, responseAbort.errorPromise])
    return { telefunctionReturn, telefunctionAborted: false }
  } catch (err) {
    if (!(err instanceof Abort)) throw err
    if (responseAbort.aborted) void endLate(running, call)
    responseAbort.abort(err.abortValue)
    return { telefunctionReturn: err.abortValue, telefunctionAborted: true }
  }
}

/** The page has its Abort already: releases what the telefunction still returns, and reports its error. */
async function endLate(running: Promise<unknown>, call: Call): Promise<void> {
  try {
    const telefunctionReturn = await running
    serializeTelefunctionResult({ ...call, telefunctionReturn, telefunctionAborted: false })
  } catch (err) {
    if (!(err instanceof Abort)) handleTelefunctionBug(err)
  }
}

async function run(runContext: Call): Promise<unknown> {
  const { handler, telefunctionArgs, requestExtensions } = runContext
  const { extensions } = runContext.serverConfig

  /** Restore unified context before executing `fn`. */
  const withContext = <T>(fn: () => T): T => restoreContext(runContext.context, fn)

  let result: unknown
  try {
    result = withContext(() => handler.apply(null, telefunctionArgs))
    assertTelefunctionResult(result, runContext)
    if (isPromise(result)) result = await result
  } catch (err) {
    validateTelefunctionError(err, runContext)
    throw err
  }

  for (const ext of extensions) {
    const hooks = ext.hooks
    const data = requestExtensions[ext.name]
    if (!hooks?.onTelefunctionResult || !data) continue
    const { onTelefunctionResult } = hooks
    result = await withContext(() => onTelefunctionResult.call(hooks, { result, data }))
  }
  return result
}

function assertTelefunctionResult(result: unknown, id: TelefuncId): void {
  assertUsage(
    isPromise(result) || isAsyncGenerator(result),
    `The telefunction ${formatTelefuncId(id)} did not return a promise or async generator. A telefunction should always be defined as \`async function\` or \`async function*\`.`,
  )
}
