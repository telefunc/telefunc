export { clientStates }
export type { ClientState }

import { getGlobalObject } from '../utils/getGlobalObject.js'
import type { Call } from './remoteTelefunctionCall.js'
import type { Endpoint } from './remoteTelefunctionCall/resolveEndpoint.js'
import type { Session } from '../wire-protocol/channel/client/Session.js'

/** A `createClient()` client's endpoint, and what its calls run with. */
type ClientState = Endpoint & {
  /** Runs a call in this process: set by `new Telefunc({ telefunctions, client })`. */
  invoke: ((call: Call) => Promise<unknown>) | null
  /** Its page's sessions, by URL. */
  sessions: Map<string, Session>
}

// Own module so server entries bind a client without pulling in the HTTP and channel client.
const { clientStates } = getGlobalObject('client/clientState.ts', () => ({
  clientStates: new WeakMap<object, ClientState>(),
}))
