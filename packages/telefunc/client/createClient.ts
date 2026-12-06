export { createClient }
export type { Client, ClientOptions }

import { remoteTelefunctionCall, mergeHeaders } from './remoteTelefunctionCall.js'
import { withContext, getPendingContext, type ClientCallContext } from './withContext.js'
import { randomUuid } from '../utils/randomUuid.js'

// As on the server, a thenable is awaited first; an async generator's call is iterated with `for await`, or awaited.
type Promisify<T> = T extends PromiseLike<infer U>
  ? Promise<Awaited<U>>
  : T extends AsyncIterable<any>
    ? T & Promise<T>
    : Promise<Awaited<T>>

type ExtraPromiseKeys<R> = R extends Promise<any> ? Exclude<keyof R, keyof Promise<any>> : never

type ClientThis<F> = void extends ThisParameterType<F>
  ? unknown
  : undefined extends ThisParameterType<F>
    ? unknown
    : null extends ThisParameterType<F>
      ? unknown
      : ThisParameterType<F>

// Keep generics and overloads when the client can use the original promise-returning signature.
type ClientMethod<F> = F extends (...args: infer Args) => infer Return
  ? [F, keyof F | ExtraPromiseKeys<Return>, void] extends [
      (...args: any[]) => Promise<any>,
      never,
      ThisParameterType<F>,
    ]
    ? F
    : (this: ClientThis<F>, ...args: Args) => Promisify<Return>
  : never

type Client<Api> = {
  [K in keyof Api as K extends 'then' ? never : K]: ClientMethod<Api[K]>
}

type ClientOptions = {
  url?: string
  headers?: Record<string, string>
}

function createClient<Api extends Record<string, any>>(options: ClientOptions = {}): Client<Api> {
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
        // `useData()` caches a call by its `_key`: clients of different servers or default headers mustn't share it.
        Object.defineProperty(caller, '_key', {
          enumerable: true,
          get: () => JSON.stringify([options.url ?? '', Array.from(new Headers(options.headers)), prop]),
        })
        Object.defineProperty(caller, 'name', { value: prop })
        callers.set(prop, caller)
      }

      return caller
    },
  })
}
