export { remoteTelefunctionCall, callTelefunction }
export type { Call }

import { makeHttpRequest } from './remoteTelefunctionCall/makeHttpRequest.js'
import {
  serializeTelefunctionArguments,
  serializedAgain,
} from './remoteTelefunctionCall/serializeTelefunctionArguments.js'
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
import { formatTelefuncId, type TelefuncId } from '../shared/TelefuncId.js'
import type { ClientReviverContext } from '../wire-protocol/values/types.js'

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
  return makeCall(id, options?.signal, (abort) => startCall({ id, args, abort, options }, client))
}

function makeCall(
  id: TelefuncId,
  signal: AbortSignal | undefined,
  start: (abort: CallAbort) => Promise<unknown>,
): Promise<unknown> {
  const abort = new CallAbort(id, signal)
  let result: Promise<unknown>
  if (abort.signal.aborted) {
    // Aborted before it's made, the call reads none of its arguments.
    result = abort.rejectCall()
  } else {
    result = start(abort)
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
  const callContext = resolveCallContext(id, abort, options, client)
  const { serializedCall, ...serialized } = serializeTelefunctionArguments(callContext, args)
  const callAgain = callAgainOf(id, client, options, serializedCall)
  return makeHttpRequest({ ...callContext, ...serialized, callAgain })
}

function resolveCallContext(
  id: TelefuncId,
  abort: CallAbort,
  options: ClientCallContext | null,
  client: ClientState | null,
) {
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

/** Sends `serializedCall` again: the arguments as the call sent them, which the caller may have changed since. Calling
 *  again takes its own `signal`: the first call's belongs to that call. */
function callAgainOf(
  id: TelefuncId,
  client: ClientState | null,
  options: ClientCallContext | null,
  serializedCall: string | undefined,
): ClientReviverContext['callAgain'] {
  const callAgain: ClientReviverContext['callAgain'] = ({ signal } = {}) => {
    assertUsage(
      serializedCall !== undefined,
      `Cannot call the telefunction ${formatTelefuncId(id)} again: a file, a stream, a function or another value sent alongside its arguments is sent once. Pass it only values that serialize, such as strings, numbers and plain objects.`,
    )
    return makeCall(id, signal, (abort) => {
      const callContext = resolveCallContext(id, abort, options, client)
      return makeHttpRequest({ ...callContext, ...serializedAgain(serializedCall, callContext.session), callAgain })
    })
  }
  return callAgain
}
