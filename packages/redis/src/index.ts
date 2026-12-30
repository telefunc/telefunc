export { installRedis }
export type { InstallRedisOptions }

import { checkClientOptions, deploymentOf, type RedisClient } from './connection/ioredis.js'
import { installBackend } from 'telefunc/__internal'
import { RedisBackend } from './RedisBackend.js'
import { RedisConnection } from './connection/RedisConnection.js'
import { DEFAULT_PREFIX } from './commands/keys.js'

/** Installs the Redis backend, so Broadcast and Room work across instances.
 *  Pair with sticky-session routing at the load balancer so each client's
 *  channel traffic stays on one instance. */
function installRedis(redis: RedisClient, options: InstallRedisOptions = {}): void {
  checkClientOptions(redis)
  const prefix = options.prefix ?? DEFAULT_PREFIX
  // A module evaluated again (a dev server, HMR) builds a new client for the
  // same deployment, which keeps the backend.
  const backend = installBackend(
    () => new RedisBackend(new RedisConnection({ redis, prefix })),
    ['redis', deploymentOf(redis), prefix],
  )
  backend.connection.holdFor(redis)
}

type InstallRedisOptions = {
  /** Default: `tf:`. */
  prefix?: string
}
