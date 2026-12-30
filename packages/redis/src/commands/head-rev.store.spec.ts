// A head's revision on Redis and Valkey: the script stores the revision the
// exchange's caller minted, as the head's `rev`, so a head's revision never repeats under its id whatever the store's
// clock does. Two creates of one id with the head's lapse
// between them carry different revisions.
import type { Redis } from 'ioredis'
import { afterAll, afterEach, describe, expect, it, vi } from 'vitest'
import { Room } from '@telefunc/room'
import { getRoomPlane } from '@telefunc/room/backend'
import { endReached, reached, runs, STORES } from '../../test/stores.js'
import { RedisRoomDriver } from '../RedisRoomDriver.js'

afterEach(() => vi.restoreAllMocks())
afterAll(() => endReached())

/** The key of room `id`'s head. */
async function headKey(admin: Redis, id: string): Promise<string> {
  const heads = (await admin.keys(`*{${encodeURIComponent(id)}}*`)).filter((key) => key.endsWith(':head'))
  if (heads.length !== 1) throw new Error(`room ${id} has heads ${heads.join(', ')}`)
  return heads[0] ?? ''
}

/** The `rev` of room `id`'s head as the script stored it. */
async function storedRev(admin: Redis, id: string): Promise<unknown> {
  const stored = await admin.get(await headKey(admin, id))
  if (stored === null) return null
  const head: unknown = JSON.parse(stored)
  return typeof head === 'object' && head !== null && 'rev' in head ? head.rev : 'none'
}

describe.runIf(runs)("a head's revision", () => {
  for (const [i, store] of STORES.entries()) {
    it(`${store.name}: each head a script stores carries the revision its exchange's caller minted`, async () => {
      const admin = await reached(store)
      const id = `rev-minted-${i}`
      // Each exchange of the room's head: the revision its caller minted, and the one the script stored.
      const exchanges: { state: string; minted: unknown; stored: unknown }[] = []
      const { compareExchangeHead } = RedisRoomDriver.prototype
      vi.spyOn(RedisRoomDriver.prototype, 'compareExchangeHead').mockImplementation(async function (
        this: RedisRoomDriver,
        roomId,
        expected,
        next,
      ) {
        const result = await compareExchangeHead.call(this, roomId, expected, next)
        if (roomId === id && result.kind === 'committed') {
          exchanges.push({ state: next.head.state, minted: next.head.rev, stored: await storedRev(admin, id) })
        }
        return result
      })
      await Room.create(id, { emptyTimeout: 600_000, departureTimeout: 600_000 })
      await Room.join(id)
      // The first join's extension of the lapse, which nothing awaits.
      await vi.waitFor(() => expect(exchanges).toHaveLength(2), { timeout: 10_000 })
      await Room.close(id)
      admin.disconnect()

      expect({
        states: exchanges.map(({ state }) => state),
        storedAsMinted: exchanges.every(({ minted, stored }) => typeof minted === 'string' && stored === minted),
        apart: new Set(exchanges.map(({ minted }) => minted)).size === exchanges.length,
      }).toEqual({ states: ['open', 'open', 'closing', 'closed'], storedAsMinted: true, apart: true })
    }, 60_000)

    it(`${store.name}: two creates of one id, with the head's lapse between them, carry different revisions`, async () => {
      const admin = await reached(store)
      const id = `rev-again-${i}`
      const revOf = async () => (await getRoomPlane().direct.reads.readHead(id))?.rev ?? null
      await Room.create(id)
      const x = await revOf()
      await Room.close(id)
      // The tombstone lapses: Redis removes its key.
      await admin.del(await headKey(admin, id))
      await Room.create(id)
      const y = await revOf()
      admin.disconnect()

      expect({ x: typeof x, y: typeof y, apart: x !== y }).toEqual({ x: 'string', y: 'string', apart: true })
    }, 60_000)
  }
})
