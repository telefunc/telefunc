export { registerClientProxy, registerClientCaller, getClientState, getClientRenderConfig }
export type { ClientState, ClientRenderConfig, LocalTelefunctionCall }

import { getGlobalObject } from '../utils/getGlobalObject.js'
import type { ClientSessions } from '../wire-protocol/channel/client/Session.js'
import type { CallAbort } from '../client/remoteTelefunctionCall/CallAbort.js'

type ClientRenderConfig = { url: string; canonicalHeaders: string }
type LocalTelefunctionCall = {
  telefunctionName: string
  args: unknown[]
  headers?: Record<string, string>
  abort: CallAbort
}
type LocalTelefunctionInvoker = (call: LocalTelefunctionCall) => Promise<unknown>
type ClientState = {
  url: string
  headers?: Record<string, string>
  fetch?: typeof globalThis.fetch
  sessions: ClientSessions
  renderConfig: ClientRenderConfig
  invoke?: LocalTelefunctionInvoker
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
