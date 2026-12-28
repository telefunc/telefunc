// A server-side room view whose subscriber connection is down while something happens to its room, on each Redis and
// Valkey the store specs run: once the subscriber is back, each lane's start read decides.
// - The room ended on purpose (closed, closed then created again, more than once too, or lapsed): its head still says
//   so, so the view closes and no lane is reported closed.
// - Nothing happened: the view receives what is published after.
// - Its server's lease lapsed, as nothing reached the store for long: the server renews it before it reads who is
//   there, so its participant stays.
// - The store lost its data (`FLUSHALL`), whether or not the room is created again: no head says the room ended, so
//   the view closes and at least one of its lanes is reported closed, as Redis may have lost what it delivers.
import { execFile } from 'node:child_process'
import { setTimeout as sleep } from 'node:timers/promises'
import { fileURLToPath } from 'node:url'
import { promisify } from 'node:util'
import { afterAll, describe, expect, it, vi } from 'vitest'
import { Broadcast, BroadcastChannel } from 'telefunc'
import { Room } from '@telefunc/room'
import { getRoomPlane } from '@telefunc/room/backend'
import { standaloneRows, type StandaloneRow } from '../test/endpoints.js'
import { joinedByAnotherServer } from '../test/servers.js'
import { runs, STORES } from '../test/stores.js'

/** Longer than a server's lease lasts (packages/room/src/server/common/constants.ts). */
const OUTAGE_MS = 126_000

const CLOSED = 'Backend subscription closed'

const rows = standaloneRows()
afterAll(() => rows.end())

const OUTAGES = [
  {
    name: 'the room closed on purpose: the view closes, and no lane is reported closed',
    during: (_at: StandaloneRow, id: string) => Room.close(id),
    closes: true,
    reported: false,
  },
  {
    name: 'the room closed and was created again: the view closes, and no lane is reported closed',
    during: async (_at: StandaloneRow, id: string) => {
      await Room.close(id)
      await Room.create(id)
    },
    closes: true,
    reported: false,
  },
  {
    name: 'the room closed, was created again, closed again and created a third time: the view closes, and no lane is reported closed',
    during: async (_at: StandaloneRow, id: string) => {
      await Room.close(id)
      await Room.create(id)
      await Room.close(id)
      await Room.create(id)
    },
    closes: true,
    reported: false,
  },
  {
    name: 'nothing happened: the view receives what is published after, and no lane is reported closed',
    during: async () => {},
    closes: false,
    reported: false,
  },
  {
    name: 'the store lost its data: the view closes, and a lane is reported closed',
    during: (at: StandaloneRow) => at.admin.flushall(),
    closes: true,
    reported: true,
  },
  {
    name: 'the store lost its data and the room was created again: the view closes, and a lane is reported closed',
    during: async (at: StandaloneRow, id: string) => {
      await at.admin.flushall()
      await Room.create(id)
    },
    closes: true,
    reported: true,
  },
]

describe.runIf(runs)("a room view's subscriber connection that is down a moment", () => {
  for (const [i, store] of STORES.entries()) {
    for (const [j, outage] of OUTAGES.entries()) {
      it(`${store.name}: ${outage.name}`, async () => {
        const at = await rows.reached(store)
        const id = `outage-${i}-${j}`
        const view = await Room.create(id)
        const texts: unknown[] = []
        const frames: number[] = []
        const unsubscribe = [
          view.subscribe((data) => void texts.push(data)),
          view.subscribeBinary((data) => void frames.push(data[0] ?? -1), { track: 'cam' }),
        ]
        const member = await Room.join(id)
        await member.publish('before')
        await member.publishBinary(new Uint8Array([1]), { track: 'cam' })
        await vi.waitFor(() => expect({ texts, frames }).toEqual({ texts: ['before'], frames: [1] }), {
          timeout: 10_000,
        })

        const reports: string[] = []
        const errors = vi.spyOn(console, 'error').mockImplementation((error) => void reports.push(String(error)))
        try {
          at.subscriber.to('')
          await outage.during(at, id)
          at.subscriber.to(at.host)
          if (outage.closes) {
            await vi.waitFor(() => expect(view.isClosed).toBe(true), { timeout: 10_000 })
            // The room the outage created again, if any.
            await Room.close(id)
          } else {
            // What is published before the subscriber is subscribed again is lost, as pub/sub keeps nothing.
            for (let tries = 0; !texts.includes('after') && tries < 50; tries++) {
              await member.publish('after')
              await sleep(200)
            }
            expect(texts).toContain('after')
            for (const stop of unsubscribe) stop()
            await member.leave()
          }
        } finally {
          errors.mockRestore()
          at.admin.disconnect()
        }

        const closed = reports.filter((report) => report.includes(CLOSED))
        expect({
          reported: closed.length > 0,
          allNotOpen: closed.every((report) => report.includes("' is not open")),
        }).toEqual({ reported: outage.reported, allNotOpen: true })
      }, 60_000)
    }

    it(`${store.name}: the room lapsed, as the server that created it is gone: the view closes, and no lane is reported closed`, async () => {
      const at = await rows.reached(store)
      const id = `outage-${i}-lapse`
      // Its head lapses 2.5 s, plus the 5 s past an unheld room's close, after its creation.
      await createdElsewhere(at.host, id, 2_500)
      const view = await Room.get(id)
      const texts: unknown[] = []
      const unsubscribe = view.subscribe((data) => void texts.push(data))
      for (let tries = 0; !texts.includes('before') && tries < 25; tries++) {
        await Room.publish(id, 'before')
        await sleep(200)
      }
      expect(texts).toContain('before')

      const reports: string[] = []
      const errors = vi.spyOn(console, 'error').mockImplementation((error) => void reports.push(String(error)))
      try {
        at.subscriber.to('')
        await vi.waitFor(async () => expect(await getRoomPlane().direct.reads.readHead(id)).toBeNull(), {
          timeout: 15_000,
          interval: 250,
        })
        at.subscriber.to(at.host)
        await vi.waitFor(() => expect(view.isClosed).toBe(true), { timeout: 10_000 })
      } finally {
        unsubscribe()
        errors.mockRestore()
        at.admin.disconnect()
      }

      expect(reports.filter((report) => report.includes(CLOSED))).toEqual([])
    }, 60_000)

    it(`${store.name}: a view that only follows its room's changes gets those made meanwhile once it is back, who left before who joined`, async () => {
      const at = await rows.reached(store)
      const id = `outage-${i}-quiet`
      await Room.create(id)
      const view = await Room.get(id)
      const topics: unknown[] = []
      const stop = view.onChange(() => topics.push(view.snapshot().meta.topic))
      await Room.setMeta(id, { topic: 'before' })
      await vi.waitFor(() => expect(topics).toContain('before'), { timeout: 10_000 })
      const people: string[] = []
      view.onLeave(() => people.push('leave'))
      view.onJoin(() => people.push('join'))
      const first = await joinedByAnotherServer(at.host, id)
      await vi.waitFor(() => expect(people).toEqual(['join']), { timeout: 10_000 })

      const reports: string[] = []
      const errors = vi.spyOn(console, 'error').mockImplementation((error) => void reports.push(String(error)))
      try {
        at.subscriber.to('')
        await vi.waitFor(() => expect(reports).not.toEqual([]), { timeout: 10_000 })
        await Room.setMeta(id, { topic: 'after' })
        await Room.removeParticipant(id, { id: first })
        await joinedByAnotherServer(at.host, id)
        expect(view.snapshot().meta.topic).toBe('before')
        // Nothing else is written to the room or read from it: the view's recovery alone brings the change.
        at.subscriber.to(at.host)
        await vi.waitFor(() => expect(topics).toContain('after'), { timeout: 10_000 })
        await vi.waitFor(() => expect(people).toEqual(['join', 'leave', 'join']), { timeout: 10_000 })
      } finally {
        stop()
        errors.mockRestore()
        await Room.close(id)
        at.admin.disconnect()
      }
    }, 60_000)

    it(`${store.name}: its server's lease lapsed meanwhile: its participant stays once it is back`, async () => {
      const at = await rows.reached(store)
      const id = `outage-${i}-lease`
      const view = await Room.create(id)
      const member = await view.join()
      const [lapses] = await at.admin.keys(`tf:0:room:{${id}}:g:*:lapses`)
      if (lapses === undefined) throw new Error(`room ${id} has no lease`)
      const [lease] = (await at.admin.hkeys(lapses)).filter((key) => key.startsWith('session:'))
      if (lease === undefined) throw new Error(`no lease hosts ${member.id}`)

      const reports: string[] = []
      const errors = vi.spyOn(console, 'error').mockImplementation((error) => void reports.push(String(error)))
      try {
        at.subscriber.to('')
        await vi.waitFor(() => expect(reports).not.toEqual([]), { timeout: 10_000 })
        await at.admin.hset(lapses, lease, '0')
        vi.useFakeTimers({ toFake: ['Date'], now: Date.now() + OUTAGE_MS })
        // A read before the server could renew its lease leaves its participant there.
        await Room.getParticipants(id)
        at.subscriber.to(at.host)
        await vi.waitFor(async () => expect(await at.admin.hget(lapses, lease)).not.toBe('0'), { timeout: 10_000 })
        const listed = await Room.getParticipants(id)
        expect(listed.map((each) => each.id)).toEqual([member.id])
      } finally {
        vi.useRealTimers()
        errors.mockRestore()
        await Room.close(id)
        at.admin.disconnect()
      }
    }, 60_000)
  }
})

// A broadcast whose subscriber connection is down: what subscribes meanwhile waits until it is back, while what took
// effect before stays so.
describe.runIf(runs)("a broadcast's subscriber connection that is down a moment", () => {
  for (const [i, store] of STORES.entries()) {
    it(`${store.name}: a subscription made meanwhile takes effect once it is back, and one that took effect stays so`, async () => {
      const at = await rows.reached(store)
      const key = `outage-broadcast-${i}`
      const channel = new BroadcastChannel<string>({ key })
      // The page the channel is returned to, whose wants a call or its wire applies.
      const page = channel
      if (!('_onPageSubscription' in page) || typeof page._onPageSubscription !== 'function')
        throw new Error('the channel takes no page subscription')
      const first = channel.subscribe(() => {})
      await first.opened
      await page._onPageSubscription('binary', true)

      const reports: string[] = []
      const errors = vi.spyOn(console, 'error').mockImplementation((error) => void reports.push(String(error)))
      const removers = [first]
      try {
        at.subscriber.to('')
        await vi.waitFor(() => expect(reports).not.toEqual([]), { timeout: 10_000 })
        const later = channel.subscribe(() => {})
        const fresh = Broadcast.subscribe(key, () => {})
        removers.push(later, fresh)
        const waits = {
          later: later.opened,
          fresh: fresh.opened,
          // The page's next want adds text and keeps binary, which took effect for it.
          pageText: page._onPageSubscription('text', true),
          pageBinary: page._onPageSubscription('binary', true),
          first: first.opened,
        }
        const settled: string[] = []
        for (const [name, wait] of Object.entries(waits)) {
          if (wait === undefined) settled.push(name)
          else void wait.then(() => settled.push(name))
        }
        await Broadcast.publish(key, 'meanwhile')
        expect(settled.sort()).toEqual(['first', 'pageBinary'])

        at.subscriber.to(at.host)
        await vi.waitFor(() => expect(settled.sort()).toEqual(['first', 'fresh', 'later', 'pageBinary', 'pageText']), {
          timeout: 10_000,
        })
      } finally {
        for (const remove of removers) remove()
        page._onPageSubscription('text', false)
        page._onPageSubscription('binary', false)
        errors.mockRestore()
        at.admin.disconnect()
      }
    }, 60_000)
  }
})

/** Creates room `id`, with `emptyTimeout`, on a server of its own that then stops, on the built packages: no server is
 *  left to close it once nothing holds it, so its head lapses. */
async function createdElsewhere(host: string, id: string, emptyTimeout: number): Promise<void> {
  const server = `
import { Redis } from 'ioredis'
import { Room } from '@telefunc/room'
import { installRedis } from '@telefunc/redis'
const [host, id, emptyTimeout] = process.argv.slice(1)
installRedis(new Redis({ host, username: 'telefunc', password: 'pw' }))
await Room.create(id, { emptyTimeout: Number(emptyTimeout) })
process.exit(0)
`
  const cwd = fileURLToPath(new URL('..', import.meta.url))
  await promisify(execFile)(process.execPath, ['--input-type=module', '-e', server, host, id, String(emptyTimeout)], {
    cwd,
  })
}
