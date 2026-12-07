export { registerClientProxy, getClientState }
export type { ClientState, Call }

import { getGlobalObject } from '../utils/getGlobalObject.js'
import type { ClientSessions } from '../wire-protocol/channel/client/Session.js'
import type { CallAbort } from '../client/remoteTelefunctionCall/CallAbort.js'
import type { ClientCallContext } from '../client/withContext.js'
import type { TelefuncId } from './TelefuncId.js'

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
  /** Runs a call in this process: set by `new Telefunc({ client })`. */
  invoke?: (call: Call) => Promise<unknown>
}

const { byProxy } = getGlobalObject('shared/clientState.ts', () => ({
  byProxy: new WeakMap<object, ClientState>(),
}))

function registerClientProxy(client: object, state: ClientState): void {
  byProxy.set(client, state)
}

function getClientState(client: object): ClientState | undefined {
  return byProxy.get(client)
}
