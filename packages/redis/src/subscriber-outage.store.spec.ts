// A server-side room view whose subscriber connection is down while something happens to its room, on the oldest and
// the newest Redis and Valkey Telefunc supports: once the subscriber is back, each lane's start read decides.
// - The room closed on purpose: its head still says so, so the view closes and nothing is reported.
// - Nothing happened: the view receives what is published after.
// - The store lost its data (`FLUSHALL`): no head is left, so each lane is reported closed, as Redis may have lost
//   what it delivers.
import { setTimeout as sleep } from 'node:timers/promises'
import { afterAll, describe, expect, it, vi } from 'vitest'
import { Room } from '@telefunc/room'
import { standaloneRows, type StandaloneRow } from '../test/endpoints.js'
import { runs, STORES } from '../test/stores.js'

const CLOSED = 'Backend subscription closed'

const rows = standaloneRows()
afterAll(() => rows.end())

const OUTAGES = [
  {
    name: 'the room closed on purpose: the view closes, and nothing is reported',
    during: (_at: StandaloneRow, id: string) => Room.close(id),
    closes: true,
    reported: false,
  },
  {
    name: 'nothing happened: the view receives what is published after, and nothing is reported',
    during: async () => {},
    closes: false,
    reported: false,
  },
  {
    name: 'the store lost its data: the view closes, and its lanes are reported closed',
    during: (at: StandaloneRow) => at.admin.flushall(),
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
  }
})
