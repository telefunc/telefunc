export { createClient, getClientState }
export type { Client, ClientOptions, ClientState }

import { callTelefunction, type Call } from './remoteTelefunctionCall.js'
import { assertTelefuncUrl } from './remoteTelefunctionCall/assertTelefuncUrl.js'
import type { Endpoint } from './remoteTelefunctionCall/resolveEndpoint.js'
import { getGlobalObject } from '../utils/getGlobalObject.js'
import { DEFAULT_CLIENT_CHANNEL_TRANSPORTS } from '../wire-protocol/constants.js'
import type { Session } from '../wire-protocol/channel/client/Session.js'

/** Each telefunction of `Api` as the client calls it. */
type Client<Api> = {
  [K in keyof Api as K extends 'then' | symbol ? never : K]: Api[K] extends (...args: infer Args) => infer Return
    ? (...args: Args) => ClientReturn<Return>
    : never
}

/** A call of an async generator is iterated with `for await`, or awaited; any other call is awaited. */
type ClientReturn<Return> = Return extends AsyncGenerator<any, any, any>
  ? Return & Promise<Return>
  : Promise<Awaited<Return>>

type ClientOptions = {
  /**
   * The URL of your Telefunc server: a pathname or a full URL.
   *
   * @default /_telefunc
   *
   * https://telefunc.com/createClient
   */
  url?: string
  /** HTTP headers sent with every call. https://telefunc.com/createClient */
  headers?: Record<string, string>
  /**
   * The function that sends the HTTP requests.
   *
   * @default globalThis.fetch
   *
   * https://telefunc.com/createClient
   */
  fetch?: typeof globalThis.fetch
}

/** A `createClient()` client's endpoint, and what its calls run with. */
type ClientState = Endpoint & {
  /** Runs a call in this process: set by `new Telefunc({ telefunctions, client })`. */
  invoke: ((call: Call) => Promise<unknown>) | null
  /** Its page's sessions, by URL. */
  sessions: Map<string, Session>
}

const { clients } = getGlobalObject('client/createClient.ts', () => ({ clients: new WeakMap<object, ClientState>() }))

function createClient<Api extends object = Record<string, any>>({
  url,
  headers,
  fetch,
}: ClientOptions = {}): Client<Api> {
  if (url !== undefined) assertTelefuncUrl(url)
  // Header names are case-insensitive: `Headers` lowercases them.
  const headerList = Array.from(new Headers(headers))
  const state: ClientState = {
    telefuncUrl: url ?? '/_telefunc',
    headers: headerList.length > 0 ? Object.fromEntries(headerList) : undefined,
    fetch,
    channel: { transports: [...DEFAULT_CLIENT_CHANNEL_TRANSPORTS] },
    stream: undefined,
    invoke: null,
    sessions: new Map(),
  }
  // `useData()`'s cache key, which the page's HTML carries: the header names tell clients apart, their values stay out.
  const keyPrefix = `telefunc:${state.telefuncUrl}:${headerList.map(([name]) => name).join(',')}:`
  const callers = new Map<string, Function>()
  const client = new Proxy({} as Client<Api>, {
    get(_target, prop) {
      // Not a thenable: `await client` returns the client.
      if (typeof prop !== 'string' || prop === 'then') return undefined
      let caller = callers.get(prop)
      if (!caller) {
        caller = (...args: unknown[]) => callTelefunction({ telefunctionName: prop }, args, state)
        Object.defineProperty(caller, '_key', { value: keyPrefix + prop })
        Object.defineProperty(caller, 'name', { value: prop })
        callers.set(prop, caller)
      }
      return caller
    },
  })
  clients.set(client, state)
  return client
}

function getClientState(client: object): ClientState | undefined {
  return clients.get(client)
}
