export { remoteTelefunctionCall, callTelefunction }
export type { Call }

import { makeHttpRequest } from './remoteTelefunctionCall/makeHttpRequest.js'
import { serializeTelefunctionArguments } from './remoteTelefunctionCall/serializeTelefunctionArguments.js'
import { resolveEndpoint } from './remoteTelefunctionCall/resolveEndpoint.js'
import { CallAbort } from './remoteTelefunctionCall/CallAbort.js'
import { getClientExtensionTypes } from './clientConfig.js'
import type { ClientState } from './clientState.js'
import { assertUsage } from '../utils/assert.js'
import { isBrowser } from '../utils/isBrowser.js'
import { setAbortController } from './abort.js'
import { getPendingContext, withContext, type ClientCallContext } from './withContext.js'
import { closeCall, setCloseHandlers, type CloseHandler } from './close.js'
import { addAsyncGeneratorMethods } from '../utils/addAsyncGeneratorMethods.js'
import { WEB_WORKER_ERROR } from '../shared/constants.js'
import { formatTelefuncId, type TelefuncId } from '../shared/TelefuncId.js'
import type { ClientReviverContext } from '../wire-protocol/values/types.js'

type Call<Args = unknown[]> = {
  id: TelefuncId
  args: Args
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

/** The bundler gives the stub to the browser. */
function assertStubCallable(): void {
  if (isBrowser()) return
  const { WorkerGlobalScope } = globalThis as typeof globalThis & { WorkerGlobalScope?: typeof Object }
  assertUsage(!(typeof WorkerGlobalScope === 'function' && globalThis instanceof WorkerGlobalScope), WEB_WORKER_ERROR)
  assertUsage(
    false,
    "A .telefunc file transformed for the browser was called on the server: make sure your bundler doesn't transform .telefunc files for the server, see https://telefunc.com/why-telefunc#what-the-browser-downloads",
  )
}

/** Every call: a stub's, or a `createClient()` client's. Or an HTTP call made again, whose `args` are its
 *  `serializedCall`. */
function callTelefunction(id: TelefuncId, args: unknown[] | string, client: ClientState | null): Promise<unknown> {
  const options = getPendingContext()
  const abort = new CallAbort(id, options?.signal)
  let result: Promise<unknown>
  let closeSent: CloseHandler[] = []
  if (abort.signal.aborted) {
    // Aborted before it's made, the call reads none of its arguments.
    result = abort.rejectCall()
  } else {
    try {
      ;({ result, closeSent } = startCall({ id, args, abort, options }, client))
    } catch (err) {
      abort.release()
      throw err
    }
    if (options?.signal) result = result.finally(() => abort.release())
  }
  setAbortController(result, abort.controller)
  setCloseHandlers(result, [() => closeCall(result, closeSent)])
  addAsyncGeneratorMethods(result)
  return result
}

type StartedCall = { result: Promise<unknown>; closeSent: CloseHandler[] }

function startCall(call: Call<unknown[] | string>, client: ClientState | null): StartedCall {
  const { id, args, abort, options } = call
  if (client?.invoke && options?.telefuncUrl === undefined && typeof args !== 'string') {
    assertUsage(
      !options?.headers,
      'Cannot send HTTP `headers` on an in-process call of a client bound by `new Telefunc({ telefunctions, client })`: pass `withContext()` a `telefuncUrl` to call the server over HTTP.',
    )
    return { result: client.invoke({ id, args, abort, options }), closeSent: [] }
  }
  const callContext = {
    ...id,
    ...resolveEndpoint(client, options),
    ...getClientExtensionTypes(),
    connectionKey: options?.channel?.connectionKey,
    channelIdleTimeout: options?.channel?.idleTimeout,
    extensions: options?.extensions,
    abort,
  }
  const { serializedCall, ...serialized } = serializeTelefunctionArguments(callContext, args)
  const callAgain = callAgainOf(id, client, options, serializedCall)
  let result = makeHttpRequest({ ...callContext, ...serialized, callAgain })
  if (serialized.usesChannels) {
    result = result.catch((err) => {
      abort.controller.abort()
      throw err
    })
  }
  return { result, closeSent: serialized.requestCloseHandlers }
}

/** Calls the telefunction again, as a live query does to refetch. It sends what the first call sent (`serializedCall`):
 *  if the app changed an object that it passed, the change isn't sent. Each call takes its own `signal`. */
function callAgainOf(
  id: TelefuncId,
  client: ClientState | null,
  options: ClientCallContext | null,
  serializedCall: string | undefined,
): ClientReviverContext['callAgain'] {
  const { signal: _, ...callOptions } = options ?? {}
  return ({ signal } = {}) => {
    assertUsage(
      serializedCall !== undefined,
      `Cannot call the telefunction ${formatTelefuncId(id)} again: a file, a stream, a function or another value sent alongside its arguments is sent once. Pass it only values that serialize, such as strings, numbers and plain objects.`,
    )
    return withContext(() => callTelefunction(id, serializedCall, client), { ...callOptions, signal })()
  }
}
