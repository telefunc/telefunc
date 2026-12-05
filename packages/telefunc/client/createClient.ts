export { createClient }
export type { Client, ClientOptions }

import { remoteTelefunctionCall } from './remoteTelefunctionCall.js'
import { withContext, getPendingContext, type ClientCallContext } from './withContext.js'
import { randomUuid } from '../utils/randomUuid.js'

// An async generator's call is iterated directly with `for await`.
type Promisify<T> = T extends Promise<any> | AsyncIterable<any> ? T : Promise<T>

type Client<Api> = {
  [K in keyof Api as K extends 'then' ? never : K]: Api[K] extends (...args: infer Args) => infer Return
    ? (...args: Args) => Promisify<Return>
    : never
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
        // `useData()` caches a call by its `_key`: clients of different servers mustn't share it.
        Object.assign(caller, { _key: `${options.url ?? ''}:${prop}` })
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
