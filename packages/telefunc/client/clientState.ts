export { setClientState, getClientState }
export type { ClientState }

import { getGlobalObject } from '../utils/getGlobalObject.js'
import type { Call } from './remoteTelefunctionCall.js'
import type { Endpoint } from './remoteTelefunctionCall/resolveRoute.js'
import type { Session } from '../wire-protocol/channel/client/Session.js'

/** A `createClient()` client's endpoint, and what its calls run with. */
type ClientState = Endpoint & {
  /** Runs a call in this process: set by `new Telefunc({ telefunctions, client })`. */
  invoke: ((call: Call) => Promise<unknown>) | null
  /** Its page's sessions, by URL. */
  sessions: Map<string, Session>
}

const { clients } = getGlobalObject('client/clientState.ts', () => ({ clients: new WeakMap<object, ClientState>() }))

function setClientState(client: object, state: ClientState): void {
  clients.set(client, state)
}

function getClientState(client: object): ClientState | undefined {
  return clients.get(client)
}
