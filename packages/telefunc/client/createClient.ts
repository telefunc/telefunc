export { createClient }
export type { Client, ClientOptions }

import { remoteTelefunctionCall, mergeHeaders } from './remoteTelefunctionCall.js'
import { withContext, getPendingContext, type ClientCallContext } from './withContext.js'
import { randomUuid } from '../utils/randomUuid.js'
import { defineClientCallerMeta } from './clientCallerMeta.js'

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
  [K in keyof Api as K extends 'then' ? never : K]: ClientMethod<Api[K]>
}

type ClientOptions = {
  url?: string
  headers?: Record<string, string>
}

function createClient<Api extends object = Record<string, any>>(options: ClientOptions = {}): Client<Api> {
  const instanceConnectionKey = randomUuid()
  const callers = new Map<string, Function>()

  return new Proxy({} as Client<Api>, {
    get(_target, prop) {
      if (prop === 'then') {
        return undefined
      }
      if (typeof prop !== 'string') {
        return undefined
      }

      let caller = callers.get(prop)
      if (!caller) {
        caller = (...args: unknown[]) => {
          const pending = getPendingContext()
          const mergedContext: ClientCallContext = {
            ...pending,
            telefuncUrl: pending?.telefuncUrl ?? options.url,
            headers: mergeHeaders(options.headers, pending?.headers),
            channel: {
              ...pending?.channel,
              connectionKey: pending?.channel?.connectionKey ?? instanceConnectionKey,
            },
          }
          return withContext(remoteTelefunctionCall, mergedContext)('', prop, args)
        }
        defineClientCallerMeta(caller, prop, options)
        callers.set(prop, caller)
      }

      return caller
    },
  })
}
