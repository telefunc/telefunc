export { createClient, getClientCallerMeta }
export type { Client, ClientOptions, ClientRenderConfig }

import { remoteTelefunctionCall, mergeHeaders, canonicalHeaders } from './remoteTelefunctionCall.js'
import { config } from './clientConfig.js'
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
  url?: string
  headers?: Record<string, string>
  fetch?: typeof globalThis.fetch
}

function createClient<Api extends object = Record<string, any>>(options: ClientOptions = {}): Client<Api> {
  const sessions: ClientSessions = new WeakMap()
  const callers = new Map<string, Function>()
  const readConfig = (): ClientRenderConfig => {
    const url = options.url ?? config.telefuncUrl ?? '/_telefunc'
    assertTelefuncUrl(url)
    return {
      url,
      canonicalHeaders: canonicalHeaders(mergeHeaders(config.headers ?? config.httpHeaders, options.headers)),
    }
  }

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
        clientCallers.set(caller, { prop, readConfig })
        callers.set(prop, caller)
      }

      return caller
    },
  })
  return client
}

type ClientRenderConfig = { url: string; canonicalHeaders: string }
type ClientCallerMeta = { prop: string; readConfig: () => ClientRenderConfig }

const { clientCallers } = getGlobalObject('client/createClient.ts', () => ({
  clientCallers: new WeakMap<Function, ClientCallerMeta>(),
}))

function getClientCallerMeta(caller: Function): ClientCallerMeta | undefined {
  return clientCallers.get(caller)
}
