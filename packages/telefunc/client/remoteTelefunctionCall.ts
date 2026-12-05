export { remoteTelefunctionCall }

import { makeHttpRequest } from './remoteTelefunctionCall/makeHttpRequest.js'
import { throwAbortError, throwIfAborted } from './remoteTelefunctionCall/errors.js'
import { serializeTelefunctionArguments } from './remoteTelefunctionCall/serializeTelefunctionArguments.js'
import { resolveClientConfig } from './clientConfig.js'
import { assertUsage } from '../utils/assert.js'
import { isBrowser } from '../utils/isBrowser.js'
import { objectAssign } from '../utils/objectAssign.js'
import { setAbortController } from './abort.js'
import { getPendingContext } from './withContext.js'
import { addAsyncGeneratorInterface } from './remoteTelefunctionCall/asyncGeneratorInterface.js'

function remoteTelefunctionCall(
  telefuncFilePath: string,
  telefunctionName: string,
  telefunctionArgs: unknown[],
): Promise<unknown> {
  assertUsage(isBrowser(), 'The Telefunc Client is meant to be run only in the browser.')

  const callClientContext = getPendingContext()

  const callContext = {}

  objectAssign(callContext, {
    telefuncFilePath,
    telefunctionName,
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
      channel: { transports: [...callClientContext.channel.transports] },
    })
  }

  if (callClientContext?.extensions) {
    objectAssign(callContext, {
      extensions: callClientContext.extensions,
    })
  }

  const abortController = createAbortController(callClientContext?.signal)
  objectAssign(callContext, { abortController })

  let telefunctionReturnPromise: Promise<unknown>
  if (abortController.signal.aborted) {
    // Aborted before it's made, the call reads none of its arguments.
    telefunctionReturnPromise = rejectAborted(telefunctionName, telefuncFilePath)
  } else {
    // The arguments are serialized at the call's invocation, where a serialization error throws.
    const { httpRequestBody, requestCloseHandlers, prepareChannels } = serializeTelefunctionArguments(
      callContext,
      telefunctionArgs,
    )
    objectAssign(callContext, { httpRequestBody, requestCloseHandlers })
    telefunctionReturnPromise = prepareChannels
      ? sendOnceChannelsPrepared(prepareChannels, callContext)
      : makeHttpRequest(callContext)
  }

  setAbortController(telefunctionReturnPromise, abortController)
  addAsyncGeneratorInterface(telefunctionReturnPromise, abortController)

  return telefunctionReturnPromise
}

/** Fails as `makeHttpRequest()` fails a call whose request its abort cut. */
async function rejectAborted(telefunctionName: string, telefuncFilePath: string): Promise<never> {
  throwAbortError(telefunctionName, telefuncFilePath, undefined)
}

/** A cold call sends what its invocation serialized and read once its claimed values' channels are prepared. */
async function sendOnceChannelsPrepared(
  prepareChannels: () => Promise<void>,
  callContext: Parameters<typeof makeHttpRequest>[0],
) {
  const headers = callContext.headers && { ...callContext.headers }
  await prepareChannels()
  throwIfAborted(callContext)
  return makeHttpRequest(callContext, headers)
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
