// `Room.host()` between servers, on Redis and Valkey: one server at a time runs a room's host, and the store refuses
// what a run that ended still sends.
import { afterAll, afterEach, describe, expect, it, vi } from 'vitest'
import { Room, type LocalParticipant } from '@telefunc/room'
import { atAnotherServer } from '../../test/servers.js'
import { endReached, reached, runs, STORES } from '../../test/stores.js'
import { RedisRoomDriver } from '../RedisRoomDriver.js'

afterAll(() => endReached())
afterEach(() => {
  vi.restoreAllMocks()
})

/** Another server hosts room `id` and saves a score. */
const saveScore = `
const { promise, resolve } = Promise.withResolvers()
await Room.host(await Room.get(id), async (room, host) => resolve(await host.setMeta({ score: 7 })))
await promise`

describe.runIf(runs)("a room's host whose server stopped", () => {
  for (const [i, store] of STORES.entries()) {
    it(`${store.name}: runs here at the first message nobody hears, from what it saved`, async () => {
      const admin = await reached(store)
      const id = `host-unheard-${i}`
      const room = await Room.create(id)
      await atAnotherServer(String(admin.options.host), id, saveScore)
      const ran: unknown[] = []
      const host = await Room.host(room, (_room, { meta }) => void ran.push(meta))
      const ranBefore = ran.length
      const me = await room.join()
      await me.send(host, 'move')
      await vi.waitFor(() => expect(ran).toHaveLength(1), { timeout: 10_000 })
      admin.disconnect()

      expect({ ranBefore, ran, meta: host.meta }).toEqual({ ranBefore: 0, ran: [{ score: 7 }], meta: { score: 7 } })
    }, 60_000)

    it(`${store.name}: runs here once its server shows no sign of life, though nobody sends`, async () => {
      const admin = await reached(store)
      const id = `host-silent-${i}`
      const room = await Room.create(id)
      const stopped = atAnotherServer(
        String(admin.options.host),
        id,
        `${saveScore}
await redis.rpush('ready', id)
await redis.blpop('stop', 20)`,
      )
      expect(await admin.blpop('ready', 10)).toEqual(['ready', id])
      const ran: unknown[] = []
      await Room.host(room, (_room, { meta }) => void ran.push(meta))
      expect(ran).toHaveLength(0)
      await admin.rpush('stop', id)
      await stopped
      await vi.waitFor(() => expect(ran).toEqual([{ score: 7 }]), { timeout: 25_000 })
      admin.disconnect()
    }, 60_000)
  }
})

describe.runIf(runs)("a run of a room's host that ended", () => {
  for (const [i, store] of STORES.entries()) {
    it(`${store.name}: what it still sends is refused, though the next run is on the same server`, async () => {
      const admin = await reached(store)
      const id = `host-former-${i}`
      const room = await Room.create(id)
      const hosts: LocalParticipant[] = []
      const heard: unknown[] = []
      room.subscribe((message) => heard.push(message))
      const { promise: released, resolve: release } = Promise.withResolvers<void>()
      const { commitLane } = RedisRoomDriver.prototype
      const reported = vi.spyOn(console, 'error').mockImplementation(() => {})
      let late: Promise<unknown> | undefined
      await Room.host(room, (_room, host) => {
        hosts.push(host)
        vi.spyOn(RedisRoomDriver.prototype, 'commitLane').mockImplementationOnce(async function (
          this: RedisRoomDriver,
          ...args
        ) {
          await released
          return await commitLane.apply(this, args)
        })
        late = host.publish('late')
        throw new Error('the run ends')
      })
      expect(reported).toHaveBeenCalledOnce()
      await Room.host(await Room.getOrCreate(id), (_room, host) => void hosts.push(host))
      release()
      await expect(late).rejects.toMatchObject({ code: 'PARTICIPANT_NOT_FOUND' })
      await hosts[1]?.publish('current')
      await vi.waitFor(() => expect(heard).toEqual(['current']), { timeout: 10_000 })
      admin.disconnect()

      expect(hosts.map((host) => host.id)).toEqual([hosts[0]?.id, hosts[0]?.id])
    }, 60_000)
  }
})
