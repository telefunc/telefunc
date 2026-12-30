export { globalObject }

import type { BackendError } from 'telefunc/__internal'
import type { ClientState, RedisClient, SocketState } from './connection/ioredis.js'

/** The state the package keeps on `globalThis`, which two module graphs of one process (a
 *  dev server's) share. */
type GlobalObject = {
  /** What the backend keeps of each command client it made. */
  readonly clients: WeakMap<RedisClient, ClientState>
  /** What the backend keeps of each socket its requests were written to. */
  readonly sockets: WeakMap<object, SocketState>
  /** The failures that are a refusal that stands (`isRefusal()`), and whether each is a
   *  refused login (`isLoginRefusal()`). */
  readonly refusals: WeakMap<BackendError, boolean>
  /** The failures of a Redis that is away (`isAway()`). */
  readonly outages: WeakSet<BackendError>
}

declare global {
  var _telefunc_redis: GlobalObject | undefined
}

const globalObject: GlobalObject = (globalThis._telefunc_redis ??= {
  clients: new WeakMap(),
  sockets: new WeakMap(),
  refusals: new WeakMap(),
  outages: new WeakSet(),
})
