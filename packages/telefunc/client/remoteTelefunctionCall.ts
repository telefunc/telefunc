export { remoteTelefunctionCall, callTelefunction }
export type { Call }

import { makeHttpRequest } from './remoteTelefunctionCall/makeHttpRequest.js'
import { throwIfAborted } from './remoteTelefunctionCall/errors.js'
import { serializeTelefunctionArguments } from './remoteTelefunctionCall/serializeTelefunctionArguments.js'
import { resolveEndpoint } from './remoteTelefunctionCall/resolveEndpoint.js'
import { CallAbort } from './remoteTelefunctionCall/CallAbort.js'
import { getClientExtensionTypes } from './clientConfig.js'
import type { ClientState } from './clientState.js'
import { assertUsage } from '../utils/assert.js'
import { isBrowser } from '../utils/isBrowser.js'
import { isReactNative } from '../utils/isReactNative.js'
import { setAbortController } from './abort.js'
import { getPendingContext, type ClientCallContext } from './withContext.js'
import { addAsyncGeneratorInterface } from './remoteTelefunctionCall/asyncGeneratorInterface.js'
import type { TelefuncId } from '../shared/TelefuncId.js'

type Call = {
  id: TelefuncId
  args: unknown[]
  abort: CallAbort
  /** What `withContext()` gave the call. */
  options: ClientCallContext | null
}

/** The call of a `.telefunc` file's stub. */
function remoteTelefunctionCall(
  telefuncFilePath: string,
  telefunctionName: string,
  telefunctionArgs: unknown[],
): Promise<unknown> {
  assertStubCallable()
  return callTelefunction({ telefunctionName, telefuncFilePath }, telefunctionArgs, null)
}

/** The bundler gives the stub to the browser and to React Native. */
function assertStubCallable(): void {
  if (isBrowser() || isReactNative()) return
  const { WorkerGlobalScope } = globalThis as typeof globalThis & { WorkerGlobalScope?: typeof Object }
  assertUsage(
    !(typeof WorkerGlobalScope === 'function' && globalThis instanceof WorkerGlobalScope),
    'A .telefunc file cannot be called inside a Web Worker: call your telefunctions with createClient() instead, see https://telefunc.com/createClient',
  )
  assertUsage(
    false,
    "A .telefunc file transformed for the browser was called on the server: make sure your bundler doesn't transform .telefunc files for the server, see https://telefunc.com/transformer",
  )
}

/** Every call: a stub's, or a `createClient()` client's. */
function callTelefunction(id: TelefuncId, args: unknown[], client: ClientState | null): Promise<unknown> {
  const options = getPendingContext()
  const abort = new CallAbort(id, options?.signal)
  let result: Promise<unknown>
  if (abort.signal.aborted) {
    // Aborted before it's made, the call reads none of its arguments.
    result = abort.rejectCall()
  } else {
    result = startCall({ id, args, abort, options }, client)
  }
  setAbortController(result, abort.controller)
  addAsyncGeneratorInterface(result, abort.controller)
  return result
}

function startCall(call: Call, client: ClientState | null): Promise<unknown> {
  const { id, args, abort, options } = call
  if (client?.invoke && options?.telefuncUrl === undefined) {
    assertUsage(
      !options?.headers,
      'Cannot send HTTP `headers` on an in-process call of a client bound by `new Telefunc({ telefunctions, client })`: pass `withContext()` a `telefuncUrl` to call the server over HTTP.',
    )
    return client.invoke(call)
  }
  const endpoint = resolveEndpoint(client, options)
  const callContext = {
    ...id,
    ...endpoint,
    // Read at the call's invocation, as a cold call sends its request once its channels' code loaded.
    fetch: endpoint.fetch ?? globalThis.fetch,
    ...getClientExtensionTypes(),
    connectionKey: options?.channel?.connectionKey,
    channelIdleTimeout: options?.channel?.idleTimeout,
    extensions: options?.extensions,
    abort,
  }
  // The arguments are serialized at the call's invocation, where a serialization error throws.
  const { httpRequestBody, requestCloseHandlers, prepareChannels } = serializeTelefunctionArguments(callContext, args)
  const request = { ...callContext, httpRequestBody, requestCloseHandlers }
  return prepareChannels ? sendOnceChannelsPrepared(prepareChannels, request) : makeHttpRequest(request)
}

/** A cold call sends what its invocation serialized and read once its claimed values' channels are prepared. */
async function sendOnceChannelsPrepared(
  prepareChannels: () => Promise<Record<string, string> | undefined>,
  callContext: Parameters<typeof makeHttpRequest>[0],
) {
  const headers = await prepareChannels()
  throwIfAborted(callContext)
  return makeHttpRequest(callContext, headers)
}
