// What a publish and a subscription are told when a Cluster's primary holds the reply, on a Cluster of Redis and
// Valkey, a primary and its replica, through an app Cluster whose nodes' `commandTimeout` is 400 ms. The primary holds
// every write and script (`CLIENT PAUSE ... WRITE`) for 2 s. - A publish is answered once the primary answers, and went
// out once, also one that waited for a new connection to a primary that answers nobody. - One the Cluster refuses for a
// moment goes out before the next one. - A subscription whose start read the primary holds reads it again, and is ready
// once the primary answers.
import { setTimeout as sleep } from 'node:timers/promises'
import { promisify } from 'node:util'
import type { Cluster } from 'ioredis'
import { afterAll, describe, expect, it, vi } from 'vitest'
import { Broadcast, ChannelOverflowError, config } from 'telefunc'
import { reaches } from '../../test/acl.js'
import { appCluster, listed, startCluster, type Forwarder, type Nodes } from '../../test/cluster.js'
import { forwarder, removeStores, runs, STORES, type Store } from '../../test/stores.js'
import { installRedis } from '../index.js'
import { isCluster } from '../connection/ioredis.js'
import { RedisConnection } from '../connection/RedisConnection.js'

const PAUSE_MS = 2_000
const HELD = "didn't answer a command of Telefunc's Redis backend within 400 ms"

let app: Cluster | undefined
let via: Forwarder[] | undefined
afterAll(() => {
  app?.disconnect()
  for (const proxy of via ?? []) proxy.close()
})

const LOGIN = { username: 'telefunc', password: 'pw' }

/** A new Cluster of the row's, whose nodes have a user of `+@all`, which the backend reaches on an app Cluster of the
 *  user `login` whose nodes' deadline is 400 ms. */
async function reached(store: Store, login: Partial<typeof LOGIN> = LOGIN): Promise<Nodes> {
  const proxies = (via ??= [await forwarder(), await forwarder()])
  app?.disconnect()
  removeStores()
  const nodes = await startCluster(store, proxies)
  for (const { admin } of listed(nodes)) {
    await admin.call('ACL', 'SETUSER', 'telefunc', 'on', '>pw', '~*', '&*', '+@all')
  }
  app = appCluster(proxies, listed(nodes), {
    redisOptions: { ...login, commandTimeout: 400 },
  })
  installRedis(app)
  await reaches(`the ${store.name} Cluster`)
  return nodes
}

function told(error: unknown) {
  if (!(error instanceof Error)) return { value: typeof error }
  return {
    name: error.name,
    code: 'code' in error ? String(error.code) : 'none',
    outcome: 'outcome' in error ? String(error.outcome) : 'none',
    held: error.message.includes(HELD),
  }
}

describe.runIf(runs)("a publish or a subscription whose reply a Cluster's primary holds", () => {
  for (const [i, store] of STORES.entries()) {
    it(`${store.name}: a publish the primary holds past the nodes' commandTimeout goes out once`, async () => {
      const { primary } = await reached(store)
      vi.spyOn(console, 'error').mockImplementation(() => {})
      const key = `held-publish-${i}`
      const { seq } = await Broadcast.publish(key, 'before')
      await primary.admin.call('CLIENT', 'PAUSE', String(PAUSE_MS), 'WRITE')
      const held = await Broadcast.publish(key, 'held')
      const after = await Broadcast.publish(key, 'after')
      vi.restoreAllMocks()

      expect([held.seq, after.seq]).toEqual([seq + 1, seq + 2])
    }, 120_000)

    it(`${store.name}: a burst behind a held publish fills the budget and releases it after delivery`, async () => {
      const { primary } = await reached(store)
      const key = `held-burst-${i}`
      const received: number[] = []
      const stop = Broadcast.subscribeBinary(key, (bytes) => void received.push(bytes[0] ?? -1))
      const bytes = new Uint8Array(64 * 1024)
      config.broadcast = { maxMemory: '512k', maxKeyMemory: '256k' }
      try {
        await stop.opened
        await Broadcast.publishBinary(key, bytes)
        await primary.admin.call('CLIENT', 'PAUSE', String(PAUSE_MS), 'WRITE')
        const expected = [0]
        for (const { start, accepted } of [
          { start: 1, accepted: 7 },
          { start: 101, accepted: 8 },
        ]) {
          let refused = 0
          const sends = Array.from({ length: 96 }, async (_, n) => {
            try {
              await Broadcast.publishBinary(key, bytes.fill(start + n))
            } catch (error) {
              if (!(error instanceof ChannelOverflowError)) throw error
              refused++
            }
          })
          bytes.fill(255)
          await sleep(0)
          const immediate = refused
          await Promise.all(sends)
          // One on its way and seven waiting, each 64 KiB plus 8 KiB overhead.
          expect(immediate).toBe(88)
          // After the first timeout the oldest send waits too, taking the last one's place.
          expect(refused).toBe(96 - accepted)
          expected.push(...Array.from({ length: accepted }, (_, n) => start + n))
          await vi.waitFor(() => expect(received).toEqual(expected), { timeout: 10_000 })
        }
      } finally {
        stop()
        config.broadcast = {}
      }
    }, 120_000)

    it(`${store.name}: publishes that time out before they reach a primary that stalls go out once`, async () => {
      // An unanswered login would fail what waits for the connection.
      const { primary } = await reached(store, {})
      vi.spyOn(console, 'error').mockImplementation(() => {})
      const packages = vi.spyOn(RedisConnection.prototype, 'runPacked')
      const key = `stalled-publish-${i}`
      const received: unknown[] = []
      const subscription = Broadcast.subscribe(key, (message) => void received.push(message))
      await subscription.opened
      await Broadcast.publish(key, 'before')
      const [connection] = packages.mock.contexts
      if (!(connection instanceof RedisConnection) || !isCluster(connection.client)) {
        throw new Error('no publish went to the Cluster')
      }
      const { client } = connection
      // The next publish makes a new connection to the primary, which doesn't answer on it yet.
      await primary.admin.call('CLIENT', 'KILL', 'TYPE', 'normal')
      await vi.waitFor(() => expect(client.nodes('master')).toEqual([]), { timeout: 10_000 })
      await promisify(client.refreshSlotsCache.bind(client))()
      // Past the publishes' timeout, and short of two, after which ioredis drops what waits for the connection.
      await primary.admin.call('CLIENT', 'PAUSE', '600', 'ALL')
      await Promise.all([Broadcast.publish(key, 'one'), Broadcast.publish(key, 'two')])
      await Broadcast.publish(key, 'after')
      await vi.waitFor(() => expect(received).toContain('after'), { timeout: 10_000 })
      subscription()
      vi.restoreAllMocks()

      expect(received).toEqual(['before', 'one', 'two', 'after'])
    }, 120_000)

    it(`${store.name}: a publish the Cluster refuses for a moment goes out before the next one`, async () => {
      const { primary } = await reached(store)
      const key = `refused-publish-${i}`
      await Broadcast.publish(key, 'before')
      await primary.admin.call('CONFIG', 'SET', 'cluster-require-full-coverage', 'no')
      const slot = String(await primary.admin.call('CLUSTER', 'KEYSLOT', `{${key}}`))
      // Refused with CLUSTERDOWN, it goes again after 100 ms.
      await primary.admin.call('CLUSTER', 'DELSLOTS', slot)
      const refused = Broadcast.publish(key, 'refused')
      await sleep(20)
      await primary.admin.call('CLUSTER', 'ADDSLOTS', slot)
      const next = Broadcast.publish(key, 'next')

      expect((await next).seq).toBe((await refused).seq + 1)
    }, 120_000)

    it(`${store.name}: a subscription whose start read is held reads it again, and is ready once the primary answers`, async () => {
      const { primary } = await reached(store)
      const reports: unknown[] = []
      vi.spyOn(console, 'error').mockImplementation((error) => void reports.push(error))
      const key = `held-start-${i}`
      const received: unknown[] = []
      await primary.admin.call('CLIENT', 'PAUSE', String(PAUSE_MS), 'WRITE')
      const subscription = Broadcast.subscribe(key, (message) => void received.push(message))
      try {
        await subscription.opened
        await Broadcast.publish(key, 'after')
        await vi.waitFor(() => expect(received).toEqual(['after']), { timeout: 10_000 })
      } finally {
        subscription()
        vi.restoreAllMocks()
      }

      // The start read sets the key's mark where none is, so it may have run.
      expect(reports.map(told)).toEqual([
        { name: 'BackendError', code: 'unreachable', outcome: 'may-have-run', held: true },
      ])
    }, 120_000)
  }
})
