export { remoteTelefunctionCall, callTelefunction }

import { makeHttpRequest, type HttpRequestContext } from './remoteTelefunctionCall/makeHttpRequest.js'
import { CallAbort } from './remoteTelefunctionCall/CallAbort.js'
import { serializeTelefunctionArguments } from './remoteTelefunctionCall/serializeTelefunctionArguments.js'
import { resolveRoute, type HttpRoute } from './remoteTelefunctionCall/resolveRoute.js'
import { assertUsage } from '../utils/assert.js'
import { isBrowser } from '../utils/isBrowser.js'
import { isReactNative } from '../utils/isReactNative.js'
import { setAbortController } from './abort.js'
import type { Call, ClientState } from '../shared/clientState.js'
import type { Session } from '../wire-protocol/channel/client/Session.js'
import type { TelefuncId } from '../shared/TelefuncId.js'
import { getPendingContext } from './withContext.js'
import { addAsyncGeneratorInterface } from './remoteTelefunctionCall/asyncGeneratorInterface.js'

/** The call of a `.telefunc` file's stub. */
function remoteTelefunctionCall(
  telefuncFilePath: string,
  telefunctionName: string,
  telefunctionArgs: unknown[],
): Promise<unknown> {
  assertStubCallable()
  return callTelefunction({ telefunctionName, telefuncFilePath }, telefunctionArgs, undefined)
}

/** A stub runs on the page or in React Native, which the bundler gave the stub. */
function assertStubCallable(): void {
  if (isBrowser() || isReactNative()) return
  const { WorkerGlobalScope } = globalThis as typeof globalThis & { WorkerGlobalScope?: typeof Object }
  assertUsage(
    !(typeof WorkerGlobalScope === 'function' && globalThis instanceof WorkerGlobalScope),
    'A browser-transformed .telefunc file cannot be called inside a Web Worker. Use createClient() from "telefunc/client" instead.',
  )
  assertUsage(
    false,
    'A browser-transformed .telefunc file was called on the server. Configure your bundler to keep the server telefunction implementation.',
  )
}

/** Every call: a stub's, or the call of a `createClient()` method. */
function callTelefunction(id: TelefuncId, args: unknown[], client: ClientState | undefined): Promise<unknown> {
  const options = getPendingContext()
  const abort = new CallAbort(id, options?.signal)
  // An aborted call reads none of its arguments.
  const result = abort.signal.aborted ? abort.rejectCall() : startCall({ id, args, abort, options }, client)
  setAbortController(result, abort.controller)
  addAsyncGeneratorInterface(result, abort.controller)
  return result
}

function startCall(call: Call, client: ClientState | undefined): Promise<unknown> {
  const route = resolveRoute(call.options, client)
  if ('invoke' in route) return route.invoke(call)
  return callOverHttp(call, route)
}

function callOverHttp(call: Call, route: HttpRoute): Promise<unknown> {
  const context = { ...route, ...call.id, abort: call.abort }
  context.session.startCall()
  let request: ReturnType<typeof serializeTelefunctionArguments>
  try {
    request = serializeTelefunctionArguments(context, call.args)
  } catch (error) {
    failCall(context)
    throw error
  }
  return sendRequest({ ...context, ...request })
}

async function sendRequest(context: HttpRequestContext): Promise<unknown> {
  try {
    return await makeHttpRequest(context)
  } catch (error) {
    context.abort.abort()
    throw error
  } finally {
    endCall(context)
  }
}

type RunningCall = { session: Session; abort: CallAbort }

function endCall(context: RunningCall): void {
  context.abort.release()
  context.session.finishCall()
}

/** A call that failed before its request: it ends, and aborts the values it already sent. */
function failCall(context: RunningCall): void {
  endCall(context)
  context.abort.abort()
}
