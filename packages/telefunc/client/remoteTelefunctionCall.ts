export { remoteTelefunctionCall, callTelefunction }
export type { Call }

import { makeHttpRequest } from './remoteTelefunctionCall/makeHttpRequest.js'
import { serializeTelefunctionArguments } from './remoteTelefunctionCall/serializeTelefunctionArguments.js'
import { resolveEndpoint } from './remoteTelefunctionCall/resolveEndpoint.js'
import { CallAbort } from './remoteTelefunctionCall/CallAbort.js'
import { getLoadedChannels, loadChannels } from './remoteTelefunctionCall/loadClientCode.js'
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
  const callContext = buildHttpCallContext(call, client)
  if (
    !getLoadedChannels() &&
    (callContext.extensionRequestTypes.length > 0 || args.some((arg) => hasChannelArg(arg)))
  ) {
    return sendAfterLoadingChannels(callContext, args)
  }
  const { httpRequestBody, requestCloseHandlers } = serializeTelefunctionArguments(callContext, args)
  return makeHttpRequest({ ...callContext, httpRequestBody, requestCloseHandlers })
}

type HttpCallContext = ReturnType<typeof buildHttpCallContext>
function buildHttpCallContext({ id, abort, options }: Call, client: ClientState | null) {
  return {
    ...id,
    ...resolveEndpoint(client, options),
    ...getClientExtensionTypes(),
    connectionKey: options?.channel?.connectionKey,
    channelIdleTimeout: options?.channel?.idleTimeout,
    extensions: options?.extensions,
    abort,
  }
}

/** Channel arguments and request extensions need the channel code, which the page loads on its first such call. */
async function sendAfterLoadingChannels(callContext: HttpCallContext, args: unknown[]): Promise<unknown> {
  // Read as the call is made: the app may change the client config's `headers` right after.
  const context = { ...callContext, headers: callContext.headers ? { ...callContext.headers } : undefined }
  await loadChannels(context.abort)
  context.abort.throwIfAborted()
  const { httpRequestBody, requestCloseHandlers } = serializeTelefunctionArguments(context, args)
  return makeHttpRequest({ ...context, httpRequestBody, requestCloseHandlers })
}

/** Whether `value` holds a function or a `ReadableStream`, which are sent over channels. */
function hasChannelArg(value: unknown, seen?: Set<unknown>): boolean {
  if (typeof value === 'function') return true
  if (typeof value !== 'object' || value === null) return false
  if (typeof ReadableStream !== 'undefined' && value instanceof ReadableStream) return true
  if (typeof Blob !== 'undefined' && value instanceof Blob) return false
  if (value instanceof Date || value instanceof RegExp || ArrayBuffer.isView(value)) return false
  seen ??= new Set()
  if (seen.has(value)) return false
  seen.add(value)
  if (Array.isArray(value)) return value.some((item) => hasChannelArg(item, seen))
  if (value instanceof Map) {
    for (const [key, item] of value) if (hasChannelArg(key, seen) || hasChannelArg(item, seen)) return true
    return false
  }
  if (value instanceof Set) {
    for (const item of value) if (hasChannelArg(item, seen)) return true
    return false
  }
  for (const key in value) {
    if (Object.hasOwn(value, key) && hasChannelArg((value as Record<string, unknown>)[key], seen)) return true
  }
  return false
}
