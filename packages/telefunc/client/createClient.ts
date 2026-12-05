export { createClient }
export type { Client, ClientOptions }

import { remoteTelefunctionCall } from './remoteTelefunctionCall.js'
import { withContext, getPendingContext, type ClientCallContext } from './withContext.js'
import { randomUuid } from '../utils/randomUuid.js'

// An async generator's call is iterated directly with `for await`, or awaited for the generator.
type Promisify<T> = T extends Promise<any>
  ? T
  : T extends PromiseLike<infer U>
    ? Promise<U>
    : T extends AsyncIterable<any>
      ? T & Promise<T>
      : Promise<T>

type Client<Api> = {
  // A method returning a promise keeps its generics and overloads, unless it has properties the client's callable lacks.
  [K in keyof Api as K extends 'then' ? never : K]: [Api[K], keyof Api[K]] extends [
    (...args: any[]) => Promise<any>,
    never,
  ]
    ? Api[K]
    : Api[K] extends (...args: infer Args) => infer Return
      ? (...args: Args) => Promisify<Return>
      : never
}

type ClientOptions = {
  url?: string
  headers?: Record<string, string>
}

function createClient<Api extends Record<string, any>>(options: ClientOptions = {}): Client<Api> {
  const instanceConnectionKey = randomUuid()
  // `useData()` caches a call by its `_key`: clients of different servers or default headers mustn't share it.
  const keyPrefix = `${options.url ?? ''}:${headersKey(options.headers)}`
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
        Object.assign(caller, { _key: `${keyPrefix}:${prop}` })
        Object.defineProperty(caller, 'name', { value: prop })
        callers.set(prop, caller)
      }

      return caller
    },
  })
}

/** Header names are case-insensitive: an override replaces the default of any case. */
function mergeHeaders(
  defaults: Record<string, string> | undefined,
  overrides: Record<string, string> | undefined,
): Record<string, string> {
  const overridden = new Set(Object.keys(overrides ?? {}).map((name) => name.toLowerCase()))
  const kept = Object.entries(defaults ?? {}).filter(([name]) => !overridden.has(name.toLowerCase()))
  return { ...Object.fromEntries(kept), ...overrides }
}

/** The same headers give the same key in any case and order, on the server and in the browser. */
function headersKey(headers: Record<string, string> = {}): string {
  const lowercased = Object.fromEntries(Object.entries(headers).map(([name, value]) => [name.toLowerCase(), value]))
  return JSON.stringify(lowercased, Object.keys(lowercased).sort())
}
