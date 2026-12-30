export { capturePg, pgConnectionTarget }

import type { LiveDatabase } from '../../../engine/liveDatabase.js'
import { assertUsage } from '../../../util/assert.js'
import { CapturedClient } from './client.js'
import { isPgPool, type PgClient, type PgPool } from './pg.js'
import { checkOutForCaller, shareReadsBeforeConnecting } from './pool.js'
import { rowFormOf } from './sharedResult.js'

const CAPTURED = Symbol.for('@telefunc/live/captured')

/** Captures every statement of a `pg.Pool` (each of its clients) or a `pg.Client`. */
function capturePg(database: PgPool | PgClient, live: LiveDatabase): void {
  assertUsage(
    !isPgPool(database) || database.totalCount === database.idleCount,
    'Wrap the database while none of the connections of its pg.Pool is in use: await the queries before, and release its clients.',
  )
  const rowForm = rowFormOf(database)
  if (!isPgPool(database)) return captureClient(database, live, rowForm)
  // Before the app's setup of the client, which may change its session: `onConnect`, then `connect` listeners.
  const attach = (client: PgClient) => {
    if (CAPTURED in client) return
    captureClient(client, live, rowForm)
    live.pooled(client, database, 'own')
    client.on?.('end', () => live.connectionEnded(client))
  }
  if (database.prependListener) database.prependListener('connect', attach)
  else database.on('connect', attach)
  // The clients it opened before.
  database.on('acquire', attach)
  const options = database.options
  const onConnect = options?.onConnect
  if (options && typeof onConnect === 'function')
    options.onConnect = (client) => {
      attach(client)
      return onConnect.call(options, client)
    }
  checkOutForCaller(database)
  if (rowForm) shareReadsBeforeConnecting(database, live, rowForm)
}

function captureClient(client: PgClient, live: LiveDatabase, rowForm: string | undefined): void {
  if (CAPTURED in client) return
  Object.defineProperty(client, CAPTURED, { value: true, configurable: true })
  const captured = new CapturedClient(client, live, rowForm)
  client.query = (config, values, callback) => captured.query(config, values, callback)
}

/** What `database` connects to, and how its sessions start. */
function pgConnectionTarget(database: PgPool | PgClient): string | undefined {
  const client = clientTelling(database)
  const parameters = client?.connectionParameters
  const startup = client?.getStartupConf?.()
  return parameters && startup && `${parameters.host}:${parameters.port} ${JSON.stringify(startup)}`
}

/** The client telling how `database` connects: a pool's is one it would open, not connected. */
function clientTelling(database: PgPool | PgClient): PgClient | undefined {
  if (!isPgPool(database)) return database
  return database.Client && new database.Client(database.options)
}
