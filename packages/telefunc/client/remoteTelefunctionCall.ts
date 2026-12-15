export { remoteTelefunctionCall }

import { makeHttpRequest } from './remoteTelefunctionCall/makeHttpRequest.js'
import { serializeTelefunctionArguments } from './remoteTelefunctionCall/serializeTelefunctionArguments.js'
import { resolveClientConfig } from './clientConfig.js'
import { assertUsage } from '../utils/assert.js'
import { isBrowser } from '../utils/isBrowser.js'
import { objectAssign } from '../utils/objectAssign.js'
import { setAbortController } from './abort.js'
import { getPendingContext, type ClientCallContext } from './withContext.js'
import { addAsyncGeneratorInterface } from './remoteTelefunctionCall/asyncGeneratorInterface.js'

function remoteTelefunctionCall(
  telefuncFilePath: string,
  telefunctionName: string,
  telefunctionArgs: unknown[],
): Promise<unknown> {
  assertUsage(isBrowser(), 'The Telefunc Client is meant to be run only in the browser.')
  return callTelefunction({ telefuncFilePath, telefunctionName, telefunctionArgs }, getPendingContext())
}

function callTelefunction(
  telefunction: { telefuncFilePath: string; telefunctionName: string; telefunctionArgs: unknown[] },
  callClientContext: ClientCallContext | null,
): Promise<unknown> {
  const callContext = {}

  objectAssign(callContext, telefunction)

  // Calling again takes its own `signal`: the first call's belongs to that call.
  objectAssign(callContext, {
    recall: ({ signal }: { signal?: AbortSignal } = {}) =>
      callTelefunction(telefunction, { ...callClientContext, signal }),
  })

  const clientConfig = resolveClientConfig()
  objectAssign(callContext, clientConfig)

  if (callClientContext?.telefuncUrl) {
    objectAssign(callContext, { telefuncUrl: callClientContext.telefuncUrl })
  }

  const connectionKey = callClientContext?.channel?.connectionKey
  if (connectionKey) {
    objectAssign(callContext, { connectionKey })
  }

  const channelIdleTimeout = callClientContext?.channel?.idleTimeout
  if (channelIdleTimeout !== undefined) {
    objectAssign(callContext, { channelIdleTimeout })
  }

  if (callClientContext?.headers) {
    objectAssign(callContext, {
      headers: { ...callContext.headers, ...callClientContext.headers },
    })
  }

  if (callClientContext?.stream?.transport) {
    objectAssign(callContext, {
      stream: { transport: callClientContext.stream.transport },
    })
  }

  if (callClientContext?.channel?.transports) {
    objectAssign(callContext, {
      channel: { transports: callClientContext.channel.transports },
    })
  }

  if (callClientContext?.extensions) {
    objectAssign(callContext, {
      extensions: callClientContext.extensions,
    })
  }

  const abortController = createAbortController(callClientContext?.signal)
  objectAssign(callContext, { abortController })

  const { httpRequestBody, requestCloseHandlers } = serializeTelefunctionArguments(callContext)
  objectAssign(callContext, { httpRequestBody, requestCloseHandlers })

  const telefunctionReturnPromise = makeHttpRequest(callContext)

  setAbortController(telefunctionReturnPromise, abortController)
  addAsyncGeneratorInterface(telefunctionReturnPromise, abortController)

  return telefunctionReturnPromise
}

/** Create an AbortController optionally wired to an external signal. */
function createAbortController(signal?: AbortSignal): AbortController {
  const abortController = new AbortController()

  if (signal) {
    if (signal.aborted) {
      abortController.abort()
    } else {
      signal.addEventListener('abort', () => abortController.abort(), { once: true })
    }
  }

  return abortController
}
