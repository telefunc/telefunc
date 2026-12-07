export { registerClientProxy, registerClientCaller, getClientState, getClientRenderConfig }
export type { ClientState, ClientRenderConfig, Call }

import { getGlobalObject } from '../utils/getGlobalObject.js'
import type { ClientSessions } from '../wire-protocol/channel/client/Session.js'
import type { CallAbort } from '../client/remoteTelefunctionCall/CallAbort.js'
import type { ClientCallContext } from '../client/withContext.js'
import type { TelefuncId } from './TelefuncId.js'

type ClientRenderConfig = { url: string; canonicalHeaders: string }
type Call = {
  id: TelefuncId
  args: unknown[]
  abort: CallAbort
  /** What `withContext()` gave the call. */
  options: ClientCallContext | null
}
type ClientState = {
  url: string
  headers?: Record<string, string>
  fetch?: typeof globalThis.fetch
  sessions: ClientSessions
  renderConfig: ClientRenderConfig
  /** Runs a call in this process: set by `new Telefunc({ client })`. */
  invoke?: (call: Call) => Promise<unknown>
}

const { byProxy, byCaller } = getGlobalObject('shared/clientState.ts', () => ({
  byProxy: new WeakMap<object, ClientState>(),
  byCaller: new WeakMap<Function, ClientRenderConfig>(),
}))

function registerClientProxy(client: object, state: ClientState): void {
  byProxy.set(client, state)
}

function registerClientCaller(caller: Function, config: ClientRenderConfig): void {
  byCaller.set(caller, config)
}

function getClientState(client: object): ClientState | undefined {
  return byProxy.get(client)
}

function getClientRenderConfig(caller: Function): ClientRenderConfig | undefined {
  return byCaller.get(caller)
}
