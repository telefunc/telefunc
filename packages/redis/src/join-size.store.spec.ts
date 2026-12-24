// A join whose meta is past the size the store commits, on Redis and Valkey: it is refused with nothing stored, and the
// inbox it opened is unsubscribed. The subscriber's UNSUBSCRIBE is held until the row saw the inbox still subscribed,
// then let go, and the row sees it gone.
import type { Redis } from 'ioredis'
import { afterAll, beforeAll, describe, expect, it, vi } from 'vitest'
import { Room } from '@telefunc/room'
import { endReached, holdUnsubscribes, oversizeJoin, reached, runs, STORES } from '../test/stores.js'

beforeAll(holdUnsubscribes)
afterAll(() => {
  vi.restoreAllMocks()
  endReached()
})

async function subscribers(admin: Redis, channels: readonly string[]): Promise<number[]> {
  const reply = await admin.call('PUBSUB', 'NUMSUB', ...channels)
  const counts = Array.isArray(reply) ? reply.filter((_, i) => i % 2 === 1) : []
  return counts.map(Number)
}

describe.runIf(runs)('a join whose meta is past the size the store commits', () => {
  for (const [i, store] of STORES.entries()) {
    it(`${store.name}: refused with nothing stored, and its inbox subscribed until its UNSUBSCRIBE, then gone`, async () => {
      const admin = await reached(store)
      const room = await Room.create(`join-${i}`)
      Room.guard(room, { anyoneCanJoin: true })
      try {
        expect(await oversizeJoin({ room, admin, subscribers: (channels) => subscribers(admin, channels) })).toEqual({
          answer: { name: 'ChannelOverflowError', outcome: 'none' },
          changed: [],
          inboxes: 1,
          whileHeld: [1],
          gone: true,
        })
      } finally {
        admin.disconnect()
      }
    }, 180_000)
  }
})
