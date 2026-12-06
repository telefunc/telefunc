export { defineClientCallerMeta }

import type { ClientOptions } from './createClient.js'

function defineClientCallerMeta(caller: Function, name: string, options: ClientOptions): void {
  // `useData()` caches a call by its `_key`: clients of different servers or default headers mustn't share it.
  Object.defineProperty(caller, '_key', {
    enumerable: true,
    get: () => JSON.stringify([options.url ?? '', Array.from(new Headers(options.headers)), name]),
  })
  Object.defineProperty(caller, 'name', { value: name })
}
