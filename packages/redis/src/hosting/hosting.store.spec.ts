// A member counts as a participant only while its own lease hosts it, as the store observes it beside the member's
// cell, on Redis and Valkey: a lease a reap ended or removed hosts no one, whatever the order of the reads and the
// reaps around it.
import type { Redis } from 'ioredis'
import { afterAll, afterEach, describe, expect, it, vi } from 'vitest'
import { BackendError } from 'telefunc'
import { Room, RoomError } from '@telefunc/room'
import type {
  CellsRead,
  JoinOperationOptions,
  OperationArgs,
  OperationName,
  OperationOf,
  OperationOptions,
  OperationResult,
  OperationValue,
} from '@telefunc/room/backend'
import {
  endLease,
  hostingLease,
  incarnationOf,
  joinedByAnotherServer,
  lapseLease,
  leaveRecordBytes,
} from '../../test/servers.js'
import { endReached, reached, runs, STORES, until } from '../../test/stores.js'
import { RedisRoomDriver } from '../RedisRoomDriver.js'

afterAll(() => endReached())
afterEach(() => {
  vi.restoreAllMocks()
  vi.useRealTimers()
})

/** What the Redis backend commits at most (packages/redis/src/commands/commands.ts). */
const CEILING = 28 * 1024 * 1024
/** How often a server checks in with its rooms (packages/room/src/server/common/constants.ts). */
const CHECK_IN_EVERY_MS = 30_000

/** Removes the cell `key` of the incarnation whose cells are `values`, as the backend removes one. */
async function removeCell(admin: Redis, values: string, key: string) {
  const incarnation = incarnationOf(values)
  await admin.hdel(values, key)
  await admin.hdel(`${incarnation}:versions`, key)
  await admin.zrem(`${incarnation}:cells`, key)
  await admin.hdel(`${incarnation}:lapses`, key)
}

/** From here on, each operation named `name` in room `id` first runs `before`, then runs as it would. */
function beforeOperation(id: string, name: string, before: () => Promise<void>): void {
  const { runOperation } = RedisRoomDriver.prototype
  async function first<N extends OperationName>(
    this: RedisRoomDriver,
    roomId: string,
    inc: string,
    operation: OperationOf<N>,
    args: OperationArgs[N],
    options?: OperationOptions,
  ): Promise<OperationResult<OperationValue[N]>> {
    if (roomId === id && operation.name === name) await before()
    return await runOperation.bind(this)(roomId, inc, operation, args, options)
  }
  vi.spyOn(RedisRoomDriver.prototype, 'runOperation').mockImplementation(first)
}

function refused(): Promise<void> {
  return Promise.reject(new BackendError({ code: 'denied', outcome: 'not-run', message: 'refused before dispatch' }))
}

/** The participants a read lists, the room's count, and whether a send to `member` by id is told it is gone. */
async function observed(id: string, member: string) {
  const listed = (await Room.getParticipants(id)).map((each) => each.id).includes(member)
  const [info] = (await Room.list({ prefix: id })).filter((each) => each.id === id)
  const sent = await Room.send(id, { id: member }, 'hello').then(
    () => 'delivered',
    (error: unknown) => (error instanceof RoomError && error.code === 'PARTICIPANT_NOT_FOUND' ? true : error),
  )
  return { listed, count: info?.count, sent }
}

describe.runIf(runs)('a member whose lease a reap ended, and then stopped', () => {
  for (const [i, store] of STORES.entries()) {
    it(`${store.name}: is no participant, and the next reader removes it with its lease`, async () => {
      const admin = await reached(store)
      const id = `hosting-ended-${i}`
      await Room.create(id)
      const member = await joinedByAnotherServer(String(admin.options.host), id)
      const { values, lease } = await hostingLease(admin, id, member)
      await lapseLease(admin, values, lease)
      beforeOperation(id, 'leave', refused)
      await Room.getParticipants(id).catch(() => {})
      vi.restoreAllMocks()
      const ended = `session:ended:${lease}`
      const stopped = await admin.hexists(values, ended)
      const seen = await observed(id, member)
      const left = [await admin.hexists(values, `m:${member}`), await admin.hexists(values, ended)]
      admin.disconnect()

      expect({ stopped, ...seen, left }).toEqual({
        stopped: 1,
        listed: false,
        count: 0,
        sent: true,
        left: [0, 0],
      })
    }, 60_000)
  }
})

describe.runIf(runs)("a server whose lease lapsed, as a stopped server's did", () => {
  for (const [i, store] of STORES.entries()) {
    it(`${store.name}: keeps its participant at its next check-in, and removes the stopped server's with its lease`, async () => {
      const admin = await reached(store)
      const id = `hosting-check-in-${i}`
      // Opens the subscriber's connection, whose pings then stay on the real clock.
      await Room.join((await Room.create(`${id}-other`)).id)
      vi.useFakeTimers({ toFake: ['setInterval', 'clearInterval'] })
      const room = await Room.create(id)
      const mine = await room.join()
      const theirs = await joinedByAnotherServer(String(admin.options.host), id)
      // The view is caught up: nothing else has the check-in read the roster.
      const joined = (await Room.get(id))?.getParticipants().map((each) => each.id)
      const left: string[] = []
      room.onLeave((participant) => left.push(participant.id))
      const own = await hostingLease(admin, id, mine.id)
      const { values, lease: stopped } = await hostingLease(admin, id, theirs)
      await lapseLease(admin, values, own.lease)
      await lapseLease(admin, values, stopped)
      await vi.advanceTimersByTimeAsync(CHECK_IN_EVERY_MS)
      const removed = await until(async () => (await admin.hexists(values, `sm:${stopped}:${theirs}`)) === 0, 10_000)
      await until(async () => left.length > 0, 10_000)
      const renewed = Number(await admin.hget(`${incarnationOf(values)}:lapses`, `session:${own.lease}`)) > Date.now()
      const listed = (await Room.getParticipants(id)).map((each) => each.id)
      await Room.close(id)
      await Room.close(`${id}-other`)
      admin.disconnect()

      expect({ joined, removed, left, renewed, listed }).toEqual({
        joined: [mine.id, theirs],
        removed: true,
        left: [theirs],
        renewed: true,
        listed: [mine.id],
      })
    }, 60_000)

    it(`${store.name}: checks in while it is still removing what a stopped server hosted`, async () => {
      const admin = await reached(store)
      const id = `hosting-removal-${i}`
      // Opens the subscriber's connection, whose pings then stay on the real clock.
      await Room.join((await Room.create(`${id}-other`)).id)
      vi.useFakeTimers({ toFake: ['setInterval', 'clearInterval'] })
      const room = await Room.create(id)
      const mine = await room.join()
      const theirs = await joinedByAnotherServer(String(admin.options.host), id)
      const { values, lease } = await hostingLease(admin, id, mine.id)
      const { lease: stopped } = await hostingLease(admin, id, theirs)
      const removal = Promise.withResolvers<void>()
      let removing = false
      beforeOperation(id, 'leave', async () => {
        removing = true
        await removal.promise
      })
      await lapseLease(admin, values, stopped)
      await vi.advanceTimersByTimeAsync(CHECK_IN_EVERY_MS)
      await vi.waitFor(() => expect(removing).toBe(true), { timeout: 10_000 })
      await lapseLease(admin, values, lease)
      await vi.advanceTimersByTimeAsync(CHECK_IN_EVERY_MS)
      const lapses = async () => Number(await admin.hget(`${incarnationOf(values)}:lapses`, `session:${lease}`))
      const renewed = await until(async () => (await lapses()) > Date.now(), 10_000)
      removal.resolve()
      const removed = await until(async () => (await admin.hexists(values, `sm:${stopped}:${theirs}`)) === 0, 10_000)
      await Room.close(id)
      await Room.close(`${id}-other`)
      admin.disconnect()

      expect({ renewed, removed }).toEqual({ renewed: true, removed: true })
    }, 60_000)
  }
})

describe.runIf(runs)('a member joined under a lease the reader’s lease scan missed', () => {
  for (const [i, store] of STORES.entries()) {
    it(`${store.name}: is listed only while its lease can host, whatever the scan saw`, async () => {
      const admin = await reached(store)
      const host = String(admin.options.host)
      const id = `hosting-missed-${i}`
      await Room.create(id)
      // The reader's member read waits until the room changed under it.
      const held = Promise.withResolvers<void>()
      let holding = true
      const { readCellPages } = RedisRoomDriver.prototype
      async function* holdingMembers(
        this: RedisRoomDriver,
        ...read: Parameters<RedisRoomDriver['readCellPages']>
      ): AsyncGenerator<CellsRead> {
        const [roomId, , prefix] = read
        if (roomId === id && prefix === 'm:' && holding) {
          holding = false
          await held.promise
        }
        yield* readCellPages.apply(this, read)
      }
      vi.spyOn(RedisRoomDriver.prototype, 'readCellPages').mockImplementation(holdingMembers)
      const reading = Room.getParticipants(id)
      // P joins under a new lease, which a reap ends.
      const p = await joinedByAnotherServer(host, id)
      const { values, lease } = await hostingLease(admin, id, p)
      await endLease(admin, values, lease)
      // Q joins live after it.
      const q = await joinedByAnotherServer(host, id)
      held.resolve()
      const listed = (await reading).map((each) => each.id)
      admin.disconnect()

      expect({ p: listed.includes(p), q: listed.includes(q) }).toEqual({ p: false, q: true })
    }, 60_000)
  }
})

describe.runIf(runs)('a reader of a lapsed lease that another reap ended first', () => {
  for (const [i, store] of STORES.entries()) {
    it(`${store.name}: rereads the members and leaves out the lease’s member`, async () => {
      const admin = await reached(store)
      const id = `hosting-ended-first-${i}`
      await Room.create(id)
      const member = await joinedByAnotherServer(String(admin.options.host), id)
      const { values, lease } = await hostingLease(admin, id, member)
      await lapseLease(admin, values, lease)
      beforeOperation(id, 'endLease', () => endLease(admin, values, lease))
      const listed = (await Room.getParticipants(id)).map((each) => each.id)
      admin.disconnect()

      expect(listed.includes(member)).toBe(false)
    }, 60_000)
  }
})

describe.runIf(runs)('a lease id that its server reused after the lease was removed', () => {
  for (const [i, store] of STORES.entries()) {
    it(`${store.name}: hosts the member joined under it again`, async () => {
      const admin = await reached(store)
      const id = `hosting-reused-${i}`
      await Room.create(id)
      // The first join commits and its reply is lost, so this server still holds its lease as never created.
      let lost = true
      const { runJoin } = RedisRoomDriver.prototype
      async function losingReply(
        this: RedisRoomDriver,
        roomId: string,
        inc: string,
        join: OperationOf<'join'>,
        args: OperationArgs['join'],
        options: JoinOperationOptions,
      ): Promise<OperationResult<OperationValue['join']>> {
        const result = await runJoin.bind(this)(roomId, inc, join, args, options)
        if (roomId === id && lost) {
          lost = false
          throw new BackendError({ code: 'unreachable', outcome: 'may-have-run', message: 'the reply was lost' })
        }
        return result
      }
      vi.spyOn(RedisRoomDriver.prototype, 'runJoin').mockImplementation(losingReply)
      await Room.join(id).catch(() => {})
      vi.restoreAllMocks()
      // A reap ends the lease and removes it.
      const [values] = await admin.keys(`tf:0:room:{${id}}:g:*:values`)
      if (values === undefined) throw new Error(`room ${id} has no cells`)
      const leases = (await admin.hkeys(values)).filter((key) => key.startsWith('session:'))
      for (const key of leases) await removeCell(admin, values, key)
      // This server joins again under the same lease id, which writes its cell anew.
      const member = await Room.join(id)
      const [listed] = (await Room.getParticipants(id)).filter((each) => each.id === member.id)
      await Room.close(id)
      admin.disconnect()

      expect(listed?.isConnected).toBe(true)
    }, 60_000)
  }
})

describe.runIf(runs)('a removal by identity whose reason fits a visible tab’s leave and not a hidden tab’s', () => {
  for (const [i, store] of STORES.entries()) {
    it(`${store.name}: goes through where the hidden tab is on an ended lease: it hosts no one, so it is not checked`, async () => {
      const admin = await reached(store)
      const id = `hosting-hidden-tab-${i}`
      await Room.create(id)
      const visible = await Room.join(id, { identity: 'u1' })
      const hidden = await joinedByAnotherServer(String(admin.options.host), id, { identity: 'u1', hidden: true })
      const { values, lease } = await hostingLease(admin, id, hidden)
      await endLease(admin, values, lease)
      // The visible tab's leave is exactly the ceiling; the hidden tab's is 14 bytes over it.
      const reason = 'r'.repeat(CEILING - leaveRecordBytes(visible.id, '', false))
      const removed = await Room.removeParticipant(id, { identity: 'u1', reason }).then(
        () => 'removed',
        (error: unknown) => (error instanceof Error ? error.name : typeof error),
      )
      const kept = {
        visible: await admin.hexists(values, `m:${visible.id}`),
        hidden: await admin.hexists(values, `m:${hidden}`),
      }
      await Room.close(id)
      admin.disconnect()

      expect({ removed, kept }).toEqual({ removed: 'removed', kept: { visible: 0, hidden: 0 } })
    }, 180_000)
  }
})

describe.runIf(runs)('a call over the size whose participant is on an ended lease', () => {
  for (const [i, store] of STORES.entries()) {
    it(`${store.name}: Room.send() by id to it is told the participant is gone, and the lease is reaped`, async () => {
      const admin = await reached(store)
      const id = `hosting-ended-target-${i}`
      await Room.create(id)
      const member = await joinedByAnotherServer(String(admin.options.host), id)
      const { values, lease } = await hostingLease(admin, id, member)
      await endLease(admin, values, lease)
      const told = await Room.send(id, { id: member }, 'x'.repeat(CEILING + 1)).then(
        () => 'resolved',
        (error: unknown) => (error instanceof RoomError ? error.code : String(error)),
      )
      const stored = await admin.hexists(values, `m:${member}`)
      admin.disconnect()

      expect({ told, stored }).toEqual({ told: 'PARTICIPANT_NOT_FOUND', stored: 0 })
    }, 60_000)

    it(`${store.name}: Room.removeParticipant() by an identity whose tabs are all on ended leases goes through, and the reap removes them`, async () => {
      const admin = await reached(store)
      const id = `hosting-ended-identity-${i}`
      await Room.create(id)
      const host = String(admin.options.host)
      const tabs = [
        await joinedByAnotherServer(host, id, { identity: 'u1' }),
        await joinedByAnotherServer(host, id, { identity: 'u1', hidden: true }),
      ]
      for (const tab of tabs) {
        const { values, lease } = await hostingLease(admin, id, tab)
        await endLease(admin, values, lease)
      }
      const removed = await Room.removeParticipant(id, { identity: 'u1', reason: 'r'.repeat(CEILING + 1) }).then(
        () => 'removed',
        (error: unknown) => (error instanceof Error ? error.name : typeof error),
      )
      const [values] = await admin.keys(`tf:0:room:{${id}}:g:*:values`)
      const stored =
        values === undefined ? [] : (await admin.hkeys(values)).filter((key) => tabs.some((tab) => key === `m:${tab}`))
      admin.disconnect()

      expect({ removed, stored }).toEqual({ removed: 'removed', stored: [] })
    }, 60_000)
  }
})
