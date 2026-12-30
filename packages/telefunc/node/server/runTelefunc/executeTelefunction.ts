export { executeTelefunction, assertTelefunctionResult }
export type { TelefunctionAnswer }

import { formatTelefuncId, type TelefuncId } from '../../../shared/TelefuncId.js'
import { Abort } from '../Abort.js'
import { restoreContext } from '../context/context.js'
import type { Context } from '../context/context.js'
import type { RequestContext } from '../context/requestContext.js'
import { assertUsage } from '../../../utils/assert.js'
import { isPromise } from '../../../utils/isPromise.js'
import { isAsyncGenerator } from '../../../utils/isAsyncGenerator.js'
import { createDeferred } from '../../../utils/createDeferred.js'
import { serializeTelefunctionResult } from './serializeTelefunctionResult.js'
import type { StreamTransport } from '../../../wire-protocol/constants.js'
import { validateTelefunctionError } from './validateTelefunctionError.js'
import type { ConfigResolved } from '../serverConfig.js'

type TelefunctionAnswer = { telefunctionReturn: unknown; telefunctionAborted: boolean }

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

function executeTelefunction(call: Call) {
  const { responseAbort } = call.requestContext
  const answer = createDeferred<TelefunctionAnswer>()
  responseAbort.answer = answer
  void run(call).catch(answer.reject)
  return answer.promise
}

async function run(runContext: Call) {
  const { responseAbort } = runContext.requestContext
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
    if (!(err instanceof Abort)) throw err
    responseAbort.abort(err.abortValue)
    return
  }

  for (const ext of extensions) {
    if (responseAbort.aborted) break
    const hooks = ext.hooks
    const data = requestExtensions[ext.name]
    if (!hooks?.onTelefunctionResult || !data) continue
    const { onTelefunctionResult } = hooks
    result = await withContext(() => onTelefunctionResult.call(hooks, { result, data }))
  }

  const answer = responseAbort.answer
  if (!answer) {
    // The page already has its Abort. Release anything the telefunction returned afterwards.
    serializeTelefunctionResult({ ...runContext, telefunctionReturn: result, telefunctionAborted: false })
    return
  }
  responseAbort.answer = undefined
  answer.resolve({ telefunctionReturn: result, telefunctionAborted: false })
}

function assertTelefunctionResult(result: unknown, id: TelefuncId): void {
  assertUsage(
    isPromise(result) || isAsyncGenerator(result),
    `The telefunction ${formatTelefuncId(id)} did not return a promise or async generator. A telefunction should always be defined as \`async function\` or \`async function*\`.`,
  )
}
