// What becomes of a `Broadcast.publish()` whose connection to a Cluster drops, on a Cluster of Redis and Valkey, a
// primary and its replica, through an app client as the Redis page sets it up, as a user of `+@all`: what a call that
// races a promotion meets when the promotion ends its connection. Dropped before the publish is sent, or while it waits
// at the primary, which holds every write (`CLIENT PAUSE ... WRITE`), it goes out once the Cluster is back, once.
import { afterAll, afterEach, describe, expect, it, vi } from 'vitest'
import { Broadcast } from 'telefunc'
import { clusterBackend, listed, type Nodes } from '../../test/cluster.js'
import { runs, STORES } from '../../test/stores.js'
import { RedisConnection } from '../connection/RedisConnection.js'

const backend = clusterBackend()
afterAll(() => backend.end())
afterEach(() => {
  vi.restoreAllMocks()
})

/** Whether the node holds a client's command, as it holds a write while its writes are paused. */
async function holdsACommand(node: Nodes['primary']): Promise<boolean> {
  const info = String(await node.admin.call('INFO', 'clients'))
  return Number(/blocked_clients:(\d+)/.exec(info)?.[1]) > 0
}

/** Before the next package of publishes is sent, `drop` runs. */
function droppingNext(drop: (connection: RedisConnection) => void) {
  const { runPacked } = RedisConnection.prototype
  vi.spyOn(RedisConnection.prototype, 'runPacked').mockImplementationOnce(async function (
    this: RedisConnection,
    ...sent: Parameters<typeof runPacked>
  ) {
    drop(this)
    return await runPacked.apply(this, sent)
  })
}

describe.runIf(runs)('a publish whose connection to a Cluster drops', () => {
  for (const [i, store] of STORES.entries()) {
    for (const point of ['before it is sent', 'while it waits at the primary']) {
      it(`${store.name}: dropped ${point}, it goes out once the Cluster is back, once`, async () => {
        const nodes = await backend.reached(store)
        const logged = vi.spyOn(console, 'error').mockImplementation(() => {})
        const key = `dropped-${i}-${point.length}`
        const { seq } = await Broadcast.publish(key, 'before')
        let dropped: ReturnType<typeof Broadcast.publish>
        if (point === 'before it is sent') {
          droppingNext((connection) => connection.client.disconnect(true))
          dropped = Broadcast.publish(key, 'dropped')
        } else {
          await nodes.primary.admin.call('CLIENT', 'PAUSE', '30000', 'WRITE')
          dropped = Broadcast.publish(key, 'dropped')
          await vi.waitFor(async () => expect(await holdsACommand(nodes.primary)).toBe(true), { timeout: 10_000 })
          for (const { admin } of listed(nodes)) await admin.call('CLIENT', 'KILL', 'USER', 'telefunc')
          await nodes.primary.admin.call('CLIENT', 'UNPAUSE')
        }
        const after = Broadcast.publish(key, 'after')
        const seqs = (await Promise.all([dropped, after])).map((published) => published.seq - seq)
        logged.mockRestore()

        expect(seqs).toEqual([1, 2])
      }, 120_000)
    }
  }
})
