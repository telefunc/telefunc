export { remoteTelefunctionCall, mergeHeaders }

import { makeHttpRequest } from './remoteTelefunctionCall/makeHttpRequest.js'
import { throwAbortError } from './remoteTelefunctionCall/errors.js'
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

  if (callClientContext?.headers && Object.keys(callClientContext.headers).length > 0) {
    objectAssign(callContext, {
      headers: mergeHeaders(callContext.headers, callClientContext.headers),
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

  let telefunctionReturnPromise: Promise<unknown>
  if (abortController.signal.aborted) {
    // Aborted before it's made, the call reads none of its arguments.
    telefunctionReturnPromise = rejectAborted(telefunctionName, telefuncFilePath)
  } else {
    const { httpRequestBody, requestCloseHandlers } = serializeTelefunctionArguments(callContext, telefunctionArgs)
    objectAssign(callContext, { httpRequestBody, requestCloseHandlers })
    telefunctionReturnPromise = makeHttpRequest(callContext)
  }

  setAbortController(telefunctionReturnPromise, abortController)
  addAsyncGeneratorInterface(telefunctionReturnPromise, abortController)

  return telefunctionReturnPromise
}

/** Fails as `makeHttpRequest()` fails a call whose request its abort cut. */
async function rejectAborted(telefunctionName: string, telefuncFilePath: string): Promise<never> {
  throwAbortError(telefunctionName, telefuncFilePath, undefined)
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

/** Header names are case-insensitive: an override replaces the default of any case. */
function mergeHeaders(
  defaults: Record<string, string> | null | undefined,
  overrides: Record<string, string> | undefined,
): Record<string, string> | undefined {
  const overridden = new Set(Object.keys(overrides ?? {}).map((name) => name.toLowerCase()))
  const kept = Object.entries(defaults ?? {}).filter(([name]) => !overridden.has(name.toLowerCase()))
  const merged = { ...Object.fromEntries(kept), ...overrides }
  return Object.keys(merged).length > 0 ? merged : undefined
}
