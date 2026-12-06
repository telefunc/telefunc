export { createClient, getClientRenderConfig }
export type { Client, ClientOptions, ClientRenderConfig }

import { remoteTelefunctionCall, canonicalHeaders } from './remoteTelefunctionCall.js'
import { getGlobalObject } from '../utils/getGlobalObject.js'
import { assertTelefuncUrl } from './remoteTelefunctionCall/resolveTelefuncUrl.js'
import type { ClientSessions } from '../wire-protocol/channel/client/Session.js'

// As on the server, a thenable is awaited first; an async generator's call is iterated with `for await`, or awaited.
type Promisify<T> = T extends PromiseLike<infer U>
  ? Promise<Awaited<U>>
  : T extends AsyncIterable<any>
    ? T & Promise<T>
    : Promise<Awaited<T>>

type ExtraPromiseKeys<R> = R extends Promise<any> ? Exclude<keyof R, keyof Promise<any>> : never

// A method returning a promise keeps its generics and overloads, unless it or its promise has properties the client's lack.
type ClientMethod<F> = F extends (...args: infer Args) => infer Return
  ? [F, keyof F | ExtraPromiseKeys<Return>] extends [(...args: any[]) => Promise<any>, never]
    ? F
    : (...args: Args) => Promisify<Return>
  : never

type Client<Api> = {
  [K in keyof Api as K extends 'then' | symbol ? never : K]: ClientMethod<Api[K]>
}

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

function createClient<Api extends object = Record<string, any>>({
  url,
  headers,
  fetch,
}: ClientOptions = {}): Client<Api> {
  if (url !== undefined) assertTelefuncUrl(url)
  // Copied so that a client keeps the headers it was created with.
  const options: ClientOptions = { url, headers: headers && { ...headers }, fetch }
  const renderConfig: ClientRenderConfig = {
    url: url ?? '/_telefunc',
    canonicalHeaders: canonicalHeaders(options.headers),
  }
  const sessions: ClientSessions = new WeakMap()
  const callers = new Map<string, Function>()

  const client = new Proxy({} as Client<Api>, {
    get(_target, prop) {
      if (prop === 'then') {
        return undefined
      }
      if (typeof prop !== 'string') {
        return undefined
      }

      let caller = callers.get(prop)
      if (!caller) {
        caller = (...args: unknown[]) => remoteTelefunctionCall('', prop, args, { options, sessions, client })
        Object.defineProperty(caller, '_key', { value: `telefunc:client:${prop}`, enumerable: true })
        Object.defineProperty(caller, 'name', { value: prop })
        clientCallers.set(caller, renderConfig)
        callers.set(prop, caller)
      }

      return caller
    },
  })
  return client
}

type ClientRenderConfig = { url: string; canonicalHeaders: string }

const { clientCallers } = getGlobalObject('client/createClient.ts', () => ({
  clientCallers: new WeakMap<Function, ClientRenderConfig>(),
}))

function getClientRenderConfig(caller: Function): ClientRenderConfig | undefined {
  return clientCallers.get(caller)
}
