export { globalObject }

import type { BackendError } from 'telefunc/__internal'
import type { ClientState, RedisClient } from './ioredis.js'

/** The state the package keeps on `globalThis`, which two module graphs of one process (a
 *  dev server's) share. */
type GlobalObject = {
  /** What the backend keeps of each command client it made. */
  readonly clients: WeakMap<RedisClient, ClientState>
  /** The scripts each socket ran, by SHA1: a socket's first request of a script sends
   *  its source (EVAL), later ones its SHA1 (EVALSHA), as Redis keeps a script it ran
   *  until it restarts or SCRIPT FLUSH. */
  readonly socketScripts: WeakMap<object, Set<string>>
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
  socketScripts: new WeakMap(),
  refusals: new WeakMap(),
  outages: new WeakSet(),
})
