export { createClient }
export type { Client, ClientOptions }

import { remoteTelefunctionCall, canonicalHeaders } from './remoteTelefunctionCall.js'
import { registerClientProxy, registerClientCaller, type ClientState } from '../shared/clientState.js'
import { assertTelefuncUrl } from './remoteTelefunctionCall/assertTelefuncUrl.js'

// As on the server, a thenable is awaited first; an async generator's call is iterated with `for await`, or awaited.
type Promisify<T> = T extends PromiseLike<infer U>
  ? Promise<ClientValue<Awaited<U>>>
  : T extends AsyncIterable<any>
    ? ClientValue<T> & Promise<ClientValue<T>>
    : Promise<Awaited<T>>

// An async generator, or a bound call's async iterable, arrives as an async generator without the source's other methods.
type ClientValue<T> = T extends ReadableStream<any>
  ? T
  : T extends AsyncIterable<infer Value, infer Return>
    ? AsyncGenerator<Value, Return, unknown>
    : T

type ExtraPromiseKeys<R> = R extends Promise<any> ? Exclude<keyof R, keyof Promise<any>> : never

// A method returning a promise keeps its generics and overloads, unless it, its promise or its value has properties the client's lack.
type ClientMethod<F> = F extends (...args: infer Args) => infer Return
  ? [F, keyof F | ExtraPromiseKeys<Return>, Awaited<Return>] extends [
      (...args: any[]) => Promise<any>,
      never,
      ClientValue<Awaited<Return>>,
    ]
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
  const endpoint = url ?? '/_telefunc'
  const headersCopy = headers && { ...headers }
  const normalizedHeaders = headersCopy && Object.keys(headersCopy).length > 0 ? headersCopy : undefined
  const state: ClientState = {
    url: endpoint,
    headers: normalizedHeaders,
    fetch,
    sessions: new WeakMap(),
    renderConfig: { url: endpoint, canonicalHeaders: canonicalHeaders(normalizedHeaders) },
  }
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
        caller = (...args: unknown[]) => remoteTelefunctionCall('', prop, args, state)
        Object.defineProperty(caller, '_key', { value: `telefunc:client:${prop}`, enumerable: true })
        Object.defineProperty(caller, 'name', { value: prop })
        registerClientCaller(caller, state.renderConfig)
        callers.set(prop, caller)
      }

      return caller
    },
  })
  registerClientProxy(client, state)
  return client
}
