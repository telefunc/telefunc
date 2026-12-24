// A join whose meta is past the size the store commits, on a Cluster of Redis and Valkey: it is refused with nothing
// stored, and the inbox it opened is unsubscribed. The subscriber's UNSUBSCRIBE is held until the row saw the inbox
// still subscribed on the node the subscriber is on, then let go, and the row sees it gone there. A Cluster's PUBSUB
// NUMSUB counts the subscribers of the node it asks, so the row asks each node and adds them up.
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from 'vitest'
import { Room } from '@telefunc/room'
import { clusterBackend, type Nodes } from '../test/cluster.js'
import { holdUnsubscribes, oversizeJoin, runs, STORES } from '../test/stores.js'

const rows = clusterBackend()
beforeAll(holdUnsubscribes)
afterAll(() => {
  vi.restoreAllMocks()
  rows.end()
})
/** The rooms a row created, closed after it, before the next row's Cluster replaces this one. */
const opened: string[] = []
afterEach(async () => {
  for (const id of opened.splice(0)) await Room.close(id).catch(() => {})
})

/** Each channel's subscribers, added up over the Cluster's nodes. */
async function subscribers({ primary, replica }: Nodes, channels: readonly string[]): Promise<number[]> {
  const counts = await Promise.all(
    [primary, replica].map(async ({ admin }) => {
      const reply = await admin.call('PUBSUB', 'NUMSUB', ...channels)
      return Array.isArray(reply) ? reply.filter((_, i) => i % 2 === 1).map(Number) : []
    }),
  )
  return channels.map((_, i) => counts.reduce((sum, node) => sum + (node[i] ?? 0), 0))
}

describe.runIf(runs)('a join whose meta is past the size the store commits, on a Cluster', () => {
  for (const [i, store] of STORES.entries()) {
    it(`${store.name}: refused with nothing stored, and its inbox subscribed until its UNSUBSCRIBE, then gone`, async () => {
      const nodes = await rows.reached(store)
      const id = `join-cluster-${i}`
      const room = await Room.create(id)
      opened.push(id)
      Room.guard(room, { anyoneCanJoin: true })
      // The primary serves every slot, so its keys are the Cluster's.
      const admin = nodes.primary.admin
      expect(await oversizeJoin({ room, admin, subscribers: (channels) => subscribers(nodes, channels) })).toEqual({
        answer: { name: 'ChannelOverflowError', outcome: 'none' },
        changed: [],
        inboxes: 1,
        whileHeld: [1],
        gone: true,
      })
    }, 180_000)
  }
})
