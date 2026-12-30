// A message reaches a participant only while its lease hosts it at the commit that delivers it, on Redis and Valkey:
// whatever a lookup or a server's view saw before. A tab's own publishes, sends and answers commit only while its
// lease hosts it. A lease hosts until a reap ended it: lapsed, it still does.
import { afterAll, afterEach, describe, expect, it, vi } from 'vitest'
import { Room, RoomError } from '@telefunc/room'
import { endLease, hostingLease, joinedByAnotherServer, lapseLease } from '../../test/servers.js'
import { endReached, reached, runs, STORES } from '../../test/stores.js'
import { RedisRoomDriver } from '../RedisRoomDriver.js'

afterAll(() => endReached())
afterEach(() => vi.restoreAllMocks())

/** Each commit to `member`'s inbox in room `id` runs `step` first, then commits as it was asked. */
function beforeInboxCommit(id: string, member: string, step: () => Promise<void>): void {
  const { commitLane } = RedisRoomDriver.prototype
  vi.spyOn(RedisRoomDriver.prototype, 'commitLane').mockImplementation(async function (
    this: RedisRoomDriver,
    target,
    payload,
    options,
  ) {
    if (target.roomId === id && target.lane.kind === 'inbox' && target.lane.member === member) await step()
    return await commitLane.call(this, target, payload, options)
  })
}

function told(error: unknown) {
  if (error instanceof RoomError) return error.code
  return error instanceof Error ? error.message : typeof error
}

describe.runIf(runs)('a Room.send() by identity whose tab was looked up while its lease hosted it', () => {
  for (const [i, store] of STORES.entries()) {
    it(`${store.name}: delivers nothing once a reap ended the lease before the inbox commit`, async () => {
      const admin = await reached(store)
      const id = `hosting-at-commit-looked-up-${i}`
      await Room.create(id)
      const tab = await Room.join(id, { identity: 'person' })
      const received: unknown[] = []
      tab.listen((message) => {
        received.push(message)
      })
      const { values, lease } = await hostingLease(admin, id, tab.id)
      beforeInboxCommit(id, tab.id, () => endLease(admin, values, lease))
      const receipts = await Room.send(id, { identity: 'person' }, 'private message')
      vi.restoreAllMocks()
      await Room.close(id)
      admin.disconnect()

      expect({ receipts: receipts.length, received }).toEqual({ receipts: 0, received: [] })
    }, 60_000)
  }
})

describe.runIf(runs)("a participant's send() to a tab its server's view lists", () => {
  for (const [i, store] of STORES.entries()) {
    it(`${store.name}: is refused once a reap ended the tab's lease, and tells the tab no leave of its own`, async () => {
      const admin = await reached(store)
      const id = `hosting-at-commit-ended-${i}`
      await Room.create(id)
      const old = await Room.join(id, { identity: 'old' })
      const received: unknown[] = []
      old.listen((message) => {
        received.push(message)
      })
      const left: unknown[] = []
      old.onLeave((err) => left.push(err))
      const { values, lease } = await hostingLease(admin, id, old.id)
      await endLease(admin, values, lease)
      const sender = await Room.join(id, { identity: 'live' })
      const sent = await sender.send(old.id, 'hello').then(() => 'delivered', told)
      const leftBySend = [...left]
      const listed = (await Room.getParticipants(id)).map((member) => member.id)
      await Room.close(id)
      admin.disconnect()

      expect({ listed, sent, received, left: leftBySend }).toEqual({
        listed: [sender.id],
        sent: 'PARTICIPANT_NOT_FOUND',
        received: [],
        left: [],
      })
    }, 60_000)
  }
})

describe.runIf(runs)('a tab whose own lease no longer hosts it', () => {
  for (const [i, store] of STORES.entries()) {
    it(`${store.name}: publishes nothing once its lease ended`, async () => {
      const admin = await reached(store)
      const id = `hosting-at-commit-publisher-${i}`
      const room = await Room.create(id)
      const tab = await Room.join(id)
      const received: unknown[] = []
      room.subscribe((message) => received.push(message))
      const { values, lease } = await hostingLease(admin, id, tab.id)
      await endLease(admin, values, lease)
      const published = await tab.publish('hello').then(() => 'published', told)
      const onTrack = await tab.publish('hello', { track: 'cursor' }).then(() => 'published', told)
      await Room.close(id)
      admin.disconnect()

      expect({ published, onTrack, received }).toEqual({
        published: 'PARTICIPANT_NOT_FOUND',
        onTrack: 'PARTICIPANT_NOT_FOUND',
        received: [],
      })
    }, 60_000)

    it(`${store.name}: sends nothing to a tab another server hosts once its lease ended`, async () => {
      const admin = await reached(store)
      const id = `hosting-at-commit-sender-${i}`
      const handle = await Room.create(id)
      const sender = await Room.join(id)
      // The sender's view lists the recipient, so the send looks no one up.
      const listed = Promise.withResolvers<void>()
      handle.onJoin((member) => {
        if (member.id !== sender.id) listed.resolve()
      })
      const recipient = await joinedByAnotherServer(String(admin.options.host), id)
      await listed.promise
      const { values, lease } = await hostingLease(admin, id, sender.id)
      await endLease(admin, values, lease)
      const sent = await sender.send(recipient, 'hello').then(() => 'delivered', told)
      await Room.close(id)
      admin.disconnect()

      expect(sent).toBe('PARTICIPANT_NOT_FOUND')
    }, 60_000)

    it(`${store.name}: is answered nothing once its lease ended after it asked`, async () => {
      const admin = await reached(store)
      const id = `hosting-at-commit-asker-${i}`
      await Room.create(id)
      const asker = await Room.join(id)
      const answerer = await Room.join(id)
      answerer.listen(async () => {
        const { values, lease } = await hostingLease(admin, id, asker.id)
        await endLease(admin, values, lease)
        return 'answer'
      })
      const answer = Promise.withResolvers<string>()
      const { commitLane } = RedisRoomDriver.prototype
      vi.spyOn(RedisRoomDriver.prototype, 'commitLane').mockImplementation(async function (
        this: RedisRoomDriver,
        target,
        payload,
        options,
      ) {
        const committed = await commitLane.call(this, target, payload, options)
        if (target.roomId === id && target.lane.kind === 'inbox' && target.lane.member === asker.id) {
          answer.resolve(committed.kind)
        }
        return committed
      })
      const asked = asker.send(answerer.id, 'question', { ack: true }).catch(told)
      const answerCommit = await answer.promise
      vi.restoreAllMocks()
      await Room.close(id)
      await asked
      admin.disconnect()

      expect(answerCommit).toBe('stale-cell')
    }, 60_000)
  }
})

describe.runIf(runs)('a tab whose own lease lapsed, which nobody found yet', () => {
  for (const [i, store] of STORES.entries()) {
    it(`${store.name}: publishes and sends, as it is in the room until a reap ended its lease`, async () => {
      const admin = await reached(store)
      const id = `hosting-at-commit-unfound-${i}`
      const room = await Room.create(id)
      const tab = await Room.join(id)
      const other = await Room.join(id)
      const received: unknown[] = []
      room.subscribe((message) => received.push(message))
      other.listen((message) => {
        received.push(message)
      })
      const { values, lease } = await hostingLease(admin, id, tab.id)
      await lapseLease(admin, values, lease)
      const published = await tab.publish('to the room').then(() => 'published', told)
      const sent = await tab.send(other.id, 'to a tab').then(() => 'delivered', told)
      await Room.close(id)
      admin.disconnect()

      expect({ published, sent, received }).toEqual({
        published: 'published',
        sent: 'delivered',
        received: ['to the room', 'to a tab'],
      })
    }, 60_000)
  }
})
