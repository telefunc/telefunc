export { checkOutForCaller, shareReadsBeforeConnecting }

// slopzero-ignore edge-top-level-node-import: Workers have it with `nodejs_compat`, which Postgres drivers need
import { AsyncResource } from 'node:async_hooks'
import type { LiveDatabase } from '../../../engine/liveDatabase.js'
import { answer } from './answer.js'
import { followUpsOf } from './client.js'
import { isSubmittable, RESERVATION, type CheckedOut, type PgCallback, type PgPool, type PgQueryConfig } from './pg.js'
import type { PgResult } from './pg.js'
import { isShareable, parsedFor, type SharedPgResult } from './sharedResult.js'

/** A live read sent with `pool.query()` joins an identical one before waiting for a connection: N clients refetching
 *  one query wait for one connection, not N. */
function shareReadsBeforeConnecting(pool: PgPool, live: LiveDatabase, rowForm: string): void {
  const query = pool.query.bind(pool)
  pool.query = (...args: unknown[]) => {
    const [config, values, callback] = args
    const queryConfig = typeof config === 'string' ? { text: config } : (config as PgQueryConfig)
    const shared =
      !isSubmittable(config) &&
      isShareable(queryConfig) &&
      live.reserveRead(pool, queryConfig.text, Array.isArray(values) ? values : (queryConfig.values ?? []), rowForm)
    if (!shared) return query(...args)
    const done = typeof values === 'function' ? (values as PgCallback) : (callback as PgCallback | undefined)
    const own = { ...queryConfig, ...(Array.isArray(values) ? { values } : {}) }
    if (shared.kind === 'joined')
      return answer(
        joinedResult(shared.joined, own, () => query(own)),
        done,
      )
    const result = query({ ...own, [RESERVATION]: shared.reservation }) as Promise<PgResult>
    // Failed before the client ran it (no connection): the reads that joined run their own.
    result.catch(() => shared.reservation.failed())
    return answer(result, done)
  }
}

/** The leader's result for a read that joined it, or the read's own when the leader failed. */
async function joinedResult(
  joined: Promise<{ result: unknown } | undefined>,
  config: PgQueryConfig,
  own: () => Promise<PgResult>,
): Promise<PgResult> {
  const leader = await joined
  return leader ? parsedFor(leader.result as SharedPgResult, config) : await own()
}

/**
 * A waiting `connect(callback)` (each `pool.query()` makes one) is called back in the caller's context, not that of
 * whoever frees a client: else its statements would run in that caller's telefunction call, and its reads would be
 * watched for the wrong client. And the client goes back to the pool only once our follow-up queries ended, so that
 * no one else's query is sent while one of ours runs.
 */
function checkOutForCaller(pool: PgPool): void {
  const connect = pool.connect.bind(pool)
  const checkOut = async () => releasedAfterFollowUps(await connect())
  pool.connect = (callback) => {
    if (!callback) return checkOut()
    return connect(
      AsyncResource.bind((err: Error | undefined, client: CheckedOut | undefined, release: unknown) => {
        if (!client) return callback(err, client, release)
        releasedAfterFollowUps(client)
        callback(err, client, client.release)
      }),
    )
  }
}

/** Makes the `release()` the pool gave `client` for this checkout wait for our follow-up queries. */
function releasedAfterFollowUps(client: CheckedOut): CheckedOut {
  const release = client.release
  client.release = (err) => {
    const pending = followUpsOf(client)
    if (!pending) return release(err)
    void releaseAfter(pending)
    async function releaseAfter(pending: Promise<void>) {
      await pending
      release(err)
    }
  }
  return client
}
