import { setTimeout as sleep } from 'node:timers/promises'
import type { Redis } from 'ioredis'
import { afterAll, describe, expect, it, onTestFinished, vi } from 'vitest'
import { Broadcast, BroadcastChannel, config } from 'telefunc'
import { Room, type LocalParticipant } from '@telefunc/room'
import { standaloneRows, type StandaloneRow } from '../../test/endpoints.js'
import { atPage } from '../../test/page.js'
import { atAnotherServer, joinedByAnotherServer, lapseHead } from '../../test/servers.js'
import { runs, STORES } from '../../test/stores.js'
import { REDIS_COMMANDS, type RedisCommand } from '../commands/commands.js'
import { RedisConnection } from '../connection/RedisConnection.js'
import { RedisRoomDriver } from '../RedisRoomDriver.js'

const CLOSED = 'Backend subscription closed'
const LOST = 'Room delivery handoff'

const rows = standaloneRows()
afterAll(() => rows.end())

const MANY = Array.from({ length: 50 }, (_, i) => `message ${i}`)

/** Runs `then` once, right before the backend runs `read`; resolves after it. */
function beforeThe(read: object, then: () => Promise<unknown>): Promise<void> {
  const { run } = RedisConnection.prototype
  const spy = vi.spyOn(RedisConnection.prototype, 'run')
  const done = Promise.withResolvers<void>()
  spy.mockImplementation(async function <Input, Output>(
    this: RedisConnection,
    command: RedisCommand<Input, Output>,
    input: Input,
  ): Promise<Output> {
    if (!Object.is(command, read)) return await run.bind(this)(command, input)
    spy.mockRestore()
    await then()
    const found = await run.bind(this)(command, input)
    done.resolve()
    return found
  })
  return done.promise
}

const publishMeanwhile = async (_at: StandaloneRow, id: string) => {
  await Room.publish(id, 'one')
  await Room.publish(id, 'two')
}

const OUTAGES = [
  {
    name: 'the room closed on purpose after more messages: the view receives them and closes, and no lane is reported closed',
    during: async (at: StandaloneRow, id: string) => {
      await publishMeanwhile(at, id)
      await Room.close(id)
    },
    closes: 'closed',
    receives: ['one', 'two'],
    textOnly: true,
    reported: false,
  },
  {
    name: 'the room closed on purpose, and the view listens to a track: it closes normally',
    during: (_at: StandaloneRow, id: string) => Room.close(id),
    closes: 'closed',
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
    closes: 'closed',
    textOnly: true,
    reported: false,
  },
  {
    name: 'the room lapsed: the view closes, and no lane is reported closed',
    during: (at: StandaloneRow, id: string) => lapseHead(at.admin, id),
    closes: 'closed',
    textOnly: true,
    reported: false,
  },
  {
    name: 'nothing happened: the view receives what is published after, and no lane is reported closed',
    during: async () => {},
    closes: null,
    receives: [],
    reported: false,
  },
  {
    name: 'messages were published: the view receives each once and in order, and no lane is reported closed',
    during: publishMeanwhile,
    closes: null,
    receives: ['one', 'two'],
    reported: false,
  },
  {
    name: 'messages were published, and more while it reads them: the view receives each once and in order, and no lane is reported closed',
    during: async (at: StandaloneRow, id: string) => {
      await publishMeanwhile(at, id)
      const read = beforeThe(REDIS_COMMANDS.keptAfter, async () => {
        // They reach the view's subscription only after the read.
        at.subscriber.hold('toClient')
        await Promise.all(MANY.map((text) => Room.publish(id, text)))
      })
      at.subscriber.to(at.host)
      await read
      at.subscriber.flow('toClient')
    },
    closes: null,
    receives: ['one', 'two', ...MANY],
    bringsBack: true,
    reported: false,
  },
  {
    name: "messages were published that Redis doesn't keep: the view closes with `NetworkError`, and no lane is reported closed",
    during: async (at: StandaloneRow, id: string) => {
      config.broadcast.maxMemory = 0
      await publishMeanwhile(at, id)
    },
    closes: 'NetworkError',
    loses: true,
    reported: false,
  },
  {
    name: 'a failover took back the message the view got: the view receives what is published instead, and no lane is reported closed',
    during: async (at: StandaloneRow, id: string) => {
      await at.admin.del(await at.admin.keys(`*{${id}}:*:semantic`))
      await publishMeanwhile(at, id)
    },
    closes: null,
    receives: ['one', 'two'],
    loses: true,
    reported: false,
  },
  {
    name: 'the store lost its data: the view closes, and a lane is reported closed',
    during: (at: StandaloneRow) => at.admin.flushall(),
    closes: 'closed',
    reported: true,
  },
  {
    name: 'the store lost its data and the room was created again: the view closes, and a lane is reported closed',
    during: async (at: StandaloneRow, id: string) => {
      await at.admin.flushall()
      await Room.create(id)
    },
    closes: 'closed',
    reported: true,
  },
]

const MISSED_CHANGES = [
  {
    name: 'another person joined, then the only one left',
    change: `const [ana] = await Room.getParticipants(id)
await Room.join(id, { meta: { name: 'Bob' } })
await Room.removeParticipant(id, { id: ana.id })`,
    told: ['join Bob', 'last from Ana', 'leave Ana'],
    present: ['Ana, Bob'],
  },
  {
    name: 'another person replaced the only one and sent a text',
    change: `const replacement = await Room.join(id, { identity: 'ana', unique: 'replace', meta: { name: 'Ana again' } })
await replacement.publish('hello')`,
    told: ['last from Ana', 'leave Ana', 'join Ana again', 'hello from Ana again'],
    present: ['Ana again'],
  },
  {
    name: 'another person replaced the only one and sent a text on the same track',
    change: `const replacement = await Room.join(id, { identity: 'ana', unique: 'replace', meta: { name: 'Ana again' } })
await replacement.publish('hello', { track: 'notes' })`,
    told: ['last from Ana', 'leave Ana', 'join Ana again', 'hello from Ana again'],
    present: ['Ana again'],
  },
  {
    name: 'another person replaced the only one, and was replaced twice, each but the first sending a text',
    change: `for (const name of ['Ana 2', 'Ana 3', 'Ana 4']) {
  const ana = await Room.join(id, { identity: 'ana', unique: 'replace', meta: { name } })
  if (name !== 'Ana 2') await ana.publish('hello')
}`,
    told: [
      'last from Ana',
      'leave Ana',
      'join Ana 3',
      'hello from Ana 3',
      'leave Ana 3',
      'join Ana 4',
      'hello from Ana 4',
    ],
    present: ['Ana 3', 'Ana 4'],
  },
]

/** The change of `MISSED_CHANGES` that has Ana joined again. */
const replaceAna = (name: string) =>
  `const replacement = await Room.join(id, { identity: 'ana', unique: 'replace', meta: { name: '${name}' } })`

// Ana and Bob are in the room. `meanwhile` happens during the cut, and `asItReads` once the view read who is there.
const CHANGES_AS_IT_READS = [
  {
    name: 'Ana was replaced, and is again, and writes to Bob',
    meanwhile: replaceAna('Ana 2'),
    asItReads: `${replaceAna('Ana 3')}
await replacement.send(bob, 'hi')`,
    told: ['leave Ana', 'join Ana 3', 'hi to Bob from Ana 3'],
    people: [{ name: 'Ana 3' }, { name: 'Bob' }],
  },
  {
    name: 'Bob left, and Ana is replaced twice and sends a text',
    meanwhile: `await Room.removeParticipant(id, { id: bob })`,
    asItReads: `await Room.join(id, { identity: 'ana', unique: 'replace', meta: { name: 'Ana 2' } })
${replaceAna('Ana 3')}
await replacement.publish('hello')`,
    told: ['leave Ana', 'join Ana 3', 'hello from Ana 3', 'leave Bob'],
    people: [{ name: 'Ana 3' }],
  },
  {
    name: 'Bob left, and Ana is replaced and changes her meta',
    meanwhile: `await Room.removeParticipant(id, { id: bob })`,
    asItReads: `${replaceAna('Ana 2')}
await replacement.setMeta({ name: 'Ana 2', status: 'back' })`,
    told: ['leave Ana', 'join Ana 2', 'leave Bob'],
    people: [{ name: 'Ana 2', status: 'back' }],
  },
]

const LOSSY_TRACKS = [
  { name: 'that never had another kind: the view goes on', before: false, meanwhile: false, closes: false },
  { name: 'whose normal message is no longer kept: the view goes on', before: true, meanwhile: false, closes: false },
  {
    name: "before a normal one that Redis doesn't keep: the view closes with `NetworkError`",
    before: false,
    meanwhile: true,
    closes: true,
  },
]

/** What `room`'s listeners hear of its people and their texts, in order. */
function heard(room: Room): string[] {
  const told: string[] = []
  room.onJoin((member) => void told.push(`join ${member.meta.name}`))
  room.onLeave((member) => void told.push(`leave ${member.meta.name}`))
  room.onEmpty(() => void told.push('empty'))
  room.subscribe((text, { from }) => void told.push(`${text} from ${from?.meta.name}`))
  room.subscribe((text, { from }) => void told.push(`${text} from ${from?.meta.name}`), { track: 'notes' })
  return told
}

/** Who `room` lists at each join, as its listener is told of it. */
function presentAtJoins(room: Room): string[] {
  const present: string[] = []
  const listed = () => room.getParticipants().map(({ meta }) => meta.name)
  room.onJoin(() => void present.push(listed().sort().join(', ')))
  return present
}

/** Puts back what the store held of room `id` at this moment, as a failover to a replica that lags does. */
async function failover(admin: Redis, id: string): Promise<() => Promise<void>> {
  const held = new Map<string, Buffer | null>()
  for (const key of await admin.keys(`*{${id}}*`)) held.set(key, await admin.dumpBuffer(key))
  return async () => {
    await admin.del(await admin.keys(`*{${id}}*`))
    for (const [key, value] of held) if (value !== null) await admin.restore(key, 0, value)
  }
}

describe.runIf(runs)("a room view's subscriber connection that is down a moment", () => {
  for (const [i, store] of STORES.entries()) {
    for (const [j, outage] of OUTAGES.entries()) {
      it(`${store.name}: ${outage.name}`, async () => {
        const at = await rows.reached(store)
        const id = `outage-${i}-${j}`
        const view = await Room.create(id)
        const texts: unknown[] = []
        const frames: number[] = []
        const closes: string[] = []
        const unsubscribe = [
          view.onClose((err) => void closes.push(err?.name ?? 'closed')),
          view.subscribe((data) => void texts.push(data)),
        ]
        const expected: number[] = []
        if (!outage.textOnly) {
          unsubscribe.push(view.subscribeBinary((data) => void frames.push(data[0] ?? -1), { track: 'cam' }))
          expected.push(1)
        }
        const member = await Room.join(id)
        await member.publish('before')
        await member.publishBinary(new Uint8Array([1]), { track: 'cam' })
        await vi.waitFor(() => expect({ texts, frames }).toEqual({ texts: ['before'], frames: expected }), {
          timeout: 10_000,
        })

        const reports: string[] = []
        const errors = vi.spyOn(console, 'error').mockImplementation((error) => void reports.push(String(error)))
        try {
          at.subscriber.to('')
          await outage.during(at, id)
          if (!outage.bringsBack) at.subscriber.to(at.host)
          if (outage.closes !== null) {
            await vi.waitFor(() => expect(closes).toEqual([outage.closes]), { timeout: 10_000 })
            expect(texts).toEqual(['before', ...(outage.receives ?? [])])
            // The room the outage created again, if any.
            await Room.close(id)
          } else {
            await member.publish('after')
            const all = ['before', ...outage.receives, 'after']
            await vi.waitFor(() => expect(texts).toEqual(all), { timeout: 10_000 })
            for (const stop of unsubscribe) stop()
            await member.leave()
          }
        } finally {
          config.broadcast = {}
          errors.mockRestore()
          at.admin.disconnect()
        }

        const closed = reports.filter((report) => report.includes(CLOSED))
        expect({
          reported: closed.length > 0,
          allNotOpen: closed.every((report) => report.includes("' is not open")),
        }).toEqual({ reported: outage.reported, allNotOpen: true })
        expect(reports.some((report) => report.includes(LOST))).toBe(outage.loses === true)
      }, 60_000)
    }

    it(`${store.name}: people join, send and leave, the last one as it comes back: the view tells who joined, each message with its sender, then who left`, async () => {
      const at = await rows.reached(store)
      const id = `outage-${i}-people`
      const view = await Room.create(id)
      const told: string[] = []
      const stops = [
        view.onJoin((member) => void told.push(`join ${member.meta.name}`)),
        view.onLeave((member) => void told.push(`leave ${member.meta.name}`)),
        view.subscribe((text, { from }) => void told.push(`${text} from ${from?.meta.name}`), { track: 'notes' }),
        view.subscribe((text, { from }) => void told.push(`${text} from ${from?.meta.name}`)),
      ]
      const leaver = await Room.join(id, { meta: { name: 'leaver' } })
      await leaver.publish('before', { track: 'notes' })
      await vi.waitFor(() => expect(told).toEqual(['join leaver', 'before from leaver']), { timeout: 10_000 })

      const errors = vi.spyOn(console, 'error').mockImplementation(() => {})
      try {
        at.subscriber.to('')
        await leaver.publish('last', { track: 'notes' })
        // On another server, as this one's view knows at once what it does itself.
        await atAnotherServer(
          at.host,
          id,
          `const joiner = await Room.join(id, { meta: { name: 'joiner' } })
await joiner.publish('hello', { track: 'notes' })
const visitor = await Room.join(id, { meta: { name: 'visitor' } })
await visitor.publish('hi')
await visitor.leave()`,
        )
        // Its event comes before the view has the leaver's last message.
        const read = beforeThe(REDIS_COMMANDS.keptAfter, () => Room.removeParticipant(id, { id: leaver.id }))
        at.subscriber.to(at.host)
        await read
        await vi.waitFor(() => expect(told).toContain('leave leaver'), { timeout: 10_000 })
      } finally {
        for (const stop of stops) stop()
        errors.mockRestore()
        await Room.close(id)
        at.admin.disconnect()
      }

      const sorted = (from: number, to: number) => told.slice(from, to).sort()
      expect(sorted(2, 4)).toEqual(['join joiner', 'join visitor'])
      expect(sorted(4, 7)).toEqual(['hello from joiner', 'hi from visitor', 'last from leaver'])
      expect(sorted(7, told.length)).toEqual(['leave leaver', 'leave visitor'])
    }, 60_000)

    for (const [j, { name, change, told, present }] of MISSED_CHANGES.entries()) {
      it(`${store.name}: ${name}: the server and its page tell it in an order that never empties the room`, async () => {
        const at = await rows.reached(store)
        const id = `outage-${i}-change-${j}`
        const room = await Room.create(id)
        const page = await atPage(room)
        const server = heard(room)
        const client = heard(page)
        const views = [presentAtJoins(room), presentAtJoins(page)]
        const ana = await Room.join(id, { identity: 'ana', meta: { name: 'Ana' } })
        const errors = vi.spyOn(console, 'error').mockImplementation(() => {})
        try {
          await vi.waitFor(() => expect(client).toEqual(['join Ana']), { timeout: 10_000 })
          at.subscriber.to('')
          await ana.publish('last', { track: 'notes' })
          await atAnotherServer(at.host, id, change)
          at.subscriber.to(at.host)
          const all = ['join Ana', ...told]
          await vi.waitFor(() => expect({ server, client }).toEqual({ server: all, client: all }), { timeout: 10_000 })
          const atJoins = ['Ana', ...present]
          expect(views).toEqual([atJoins, atJoins])
        } finally {
          await Room.close(id)
          errors.mockRestore()
          at.admin.disconnect()
        }
      }, 60_000)
    }

    it(`${store.name}: Ana is replaced, then sends 60 texts at once with Bob: the server and its page get them in order`, async () => {
      const at = await rows.reached(store)
      const id = `outage-${i}-burst`
      const room = await Room.create(id)
      const page = await atPage(room)
      const server: unknown[] = []
      const client: unknown[] = []
      room.subscribe((text) => void server.push(text))
      page.subscribe((text) => void client.push(text))
      const joined = vi.fn()
      page.onJoin(joined)
      const ana = await Room.join(id, { identity: 'ana' })
      const errors = vi.spyOn(console, 'error').mockImplementation(() => {})
      try {
        await vi.waitFor(() => expect(joined).toHaveBeenCalled(), { timeout: 10_000 })
        await ana.publish('before')
        await vi.waitFor(() => expect(client).toEqual(['before']), { timeout: 10_000 })
        at.subscriber.to('')
        const sent = await atAnotherServer(
          at.host,
          id,
          `const people = [await Room.join(id), await Room.join(id, { identity: 'ana', unique: 'replace' })]
const send = async (_, i) => ({ text: String(i), ...(await people[i % 2].publish(String(i))) })
const sent = await Promise.all(Array.from({ length: 60 }, send))
for (const { text } of sent.sort((a, b) => a.seq - b.seq)) console.log(text)`,
        )
        at.subscriber.to(at.host)
        const all = ['before', ...sent]
        await vi.waitFor(() => expect(client).toHaveLength(all.length), { timeout: 10_000 })
        expect({ server, client }).toEqual({ server: all, client: all })
      } finally {
        await Room.close(id)
        errors.mockRestore()
        at.admin.disconnect()
      }
    }, 60_000)

    for (const [j, { name, meanwhile, asItReads, told, people }] of CHANGES_AS_IT_READS.entries()) {
      it(`${store.name}: ${name} as the view reads who is there: the server and its page tell it once, and list who is there`, async () => {
        const at = await rows.reached(store)
        const id = `outage-${i}-reads-${j}`
        const room = await Room.create(id)
        const page = await atPage(room)
        const server = heard(room)
        const client = heard(page)
        await Room.join(id, { identity: 'ana', meta: { name: 'Ana' } })
        const bob = await Room.join(id, { meta: { name: 'Bob' } })
        bob.listen((text, { from }) => void server.push(`${text} to Bob from ${from?.meta.name}`))
        const withBob = (change: string) => `const bob = '${bob.id}'\n${change}`
        const errors = vi.spyOn(console, 'error').mockImplementation(() => {})
        try {
          const before = ['join Ana', 'join Bob']
          await vi.waitFor(() => expect(client).toEqual(before), { timeout: 10_000 })
          at.subscriber.to('')
          await atAnotherServer(at.host, id, withBob(meanwhile))
          const read = beforeThe(REDIS_COMMANDS.readExpiringCells, async () => {
            await atAnotherServer(at.host, id, withBob(asItReads))
            // Its events arrive before the view tells what it read.
            await sleep(300)
          })
          at.subscriber.to(at.host)
          await read
          const all = [...before, ...told]
          const atClient = all.filter((each) => !each.includes(' to Bob '))
          await vi.waitFor(() => expect({ server, client }).toEqual({ server: all, client: atClient }), {
            timeout: 10_000,
          })
          const listed = (view: Room) => view.getParticipants().map((each) => each.meta)
          const byName = expect.arrayContaining(people)
          expect({ server: listed(room), client: listed(page) }).toEqual({ server: byName, client: byName })
          expect(room.getParticipants()).toHaveLength(people.length)
        } finally {
          await Room.close(id)
          errors.mockRestore()
          at.admin.disconnect()
        }
      }, 60_000)
    }

    it(`${store.name}: the first check-in fails once the view is back, then its read of who is there: what it missed doesn't wait for the next heartbeat`, async () => {
      const at = await rows.reached(store)
      const id = `outage-${i}-check-in`
      const room = await Room.create(id)
      const told = heard(room)
      const errors = vi.spyOn(console, 'error').mockImplementation(() => {})
      try {
        await Room.join(id, { meta: { name: 'Bob' } })
        at.subscriber.to('')
        await atAnotherServer(
          at.host,
          id,
          `const ana = await Room.join(id, { meta: { name: 'Ana' } })
await ana.publish('missed')`,
        )
        for (const command of ['checkIn', 'readLaneOrder'] as const) {
          vi.spyOn(RedisRoomDriver.prototype, command).mockRejectedValueOnce(new Error('the reply was lost'))
        }
        at.subscriber.to(at.host)
        // The next heartbeat is up to 30 s away.
        await vi.waitFor(() => expect(told).toEqual(['join Bob', 'join Ana', 'missed from Ana']), { timeout: 5_000 })
      } finally {
        await Room.close(id)
        errors.mockRestore()
        at.admin.disconnect()
      }
    }, 60_000)

    it(`${store.name}: a person who came, sent a text and left as the view reads who is there, which its connection brings after the read: it tells who joined, the text, and who left`, async () => {
      const at = await rows.reached(store)
      const id = `outage-${i}-after-read`
      const room = await Room.create(id)
      const told = heard(room)
      const errors = vi.spyOn(console, 'error').mockImplementation(() => {})
      try {
        await Room.join(id, { meta: { name: 'Bob' } })
        at.subscriber.to('')
        await atAnotherServer(at.host, id, `await Room.join(id, { meta: { name: 'Cid' } })`)
        const { readLaneOrder } = RedisRoomDriver.prototype
        vi.spyOn(RedisRoomDriver.prototype, 'readLaneOrder').mockImplementationOnce(async function (
          this: RedisRoomDriver,
          ...args
        ) {
          at.subscriber.hold('toClient')
          await atAnotherServer(
            at.host,
            id,
            `const ana = await Room.join(id, { meta: { name: 'Ana' } })
await ana.publish('hi')
await ana.leave()`,
          )
          setTimeout(() => at.subscriber.flow('toClient'), 300)
          return await readLaneOrder.apply(this, args)
        })
        at.subscriber.to(at.host)
        await vi.waitFor(() => expect(told).toHaveLength(5), { timeout: 10_000 })
        expect(told).toEqual(['join Bob', 'join Cid', 'join Ana', 'hi from Ana', 'leave Ana'])
      } finally {
        await Room.close(id)
        errors.mockRestore()
        at.admin.disconnect()
      }
    }, 60_000)

    it(`${store.name}: another person joined, and the only one left goes as the view comes back: it tells who joined first`, async () => {
      const at = await rows.reached(store)
      const id = `outage-${i}-back`
      const room = await Room.create(id)
      const told: string[] = []
      room.onJoin((member) => void told.push(`join ${member.meta.name}`))
      room.onLeave((member) => void told.push(`leave ${member.meta.name}`))
      room.onEmpty(() => void told.push('empty'))
      const [ana] = await atAnotherServer(
        at.host,
        id,
        `console.log((await Room.join(id, { meta: { name: 'Ana' } })).id)`,
      )
      const errors = vi.spyOn(console, 'error').mockImplementation(() => {})
      try {
        await vi.waitFor(() => expect(told).toEqual(['join Ana']), { timeout: 10_000 })
        at.subscriber.to('')
        await atAnotherServer(at.host, id, `await Room.join(id, { meta: { name: 'Bob' } })`)
        const read = beforeThe(REDIS_COMMANDS.checkIn, async () => {
          await atAnotherServer(at.host, id, `await Room.removeParticipant(id, { id: '${ana}' })`)
          // The event of it arrives before the view reads who joined.
          await sleep(300)
        })
        at.subscriber.to(at.host)
        await read
        await vi.waitFor(() => expect(told).toHaveLength(3), { timeout: 10_000 })
        expect(told).toEqual(['join Ana', 'join Bob', 'leave Ana'])
      } finally {
        await Room.close(id)
        errors.mockRestore()
        at.admin.disconnect()
      }
    }, 60_000)

    it(`${store.name}: messages were published that Redis doesn't keep: the room's host runs again, from what it saved`, async () => {
      const at = await rows.reached(store)
      const id = `outage-${i}-host`
      const ran: unknown[] = []
      const run = async (_room: Room, host: LocalParticipant) => {
        ran.push(host.meta)
        await host.setMeta({ score: 7 })
      }
      const room = await Room.create(id)
      await Room.host(room, run)
      const closes: unknown[] = []
      room.onClose((err) => void closes.push(err?.name))
      const texts: unknown[] = []
      room.subscribe((text) => void texts.push(text))
      await Room.publish(id, 'before')
      await vi.waitFor(() => expect(texts).toEqual(['before']), { timeout: 10_000 })
      const errors = vi.spyOn(console, 'error').mockImplementation(() => {})
      try {
        config.broadcast.maxMemory = 0
        at.subscriber.to('')
        await Room.publish(id, 'missed')
        at.subscriber.to(at.host)
        await vi.waitFor(() => expect(closes).toEqual(['NetworkError']), { timeout: 10_000 })
        await Room.host(await Room.getOrCreate(id), run)
        await vi.waitFor(() => expect(ran).toEqual([{}, { score: 7 }]), { timeout: 10_000 })
      } finally {
        config.broadcast = {}
        await Room.close(id)
        errors.mockRestore()
        at.admin.disconnect()
      }
    }, 60_000)

    it(`${store.name}: a failover lost as many changes as were made since: the view reads who is there again`, async () => {
      const at = await rows.reached(store)
      const id = `outage-${i}-failover`
      const room = await Room.create(id)
      const told: string[] = []
      room.onJoin((member) => void told.push(`join ${member.meta.name}`))
      room.onLeave((member) => void told.push(`leave ${member.meta.name}`))
      const join = (name: string) => atAnotherServer(at.host, id, `await Room.join(id, { meta: { name: '${name}' } })`)
      await join('Ana')
      const failOver = await failover(at.admin, id)
      await join('Bob')
      const errors = vi.spyOn(console, 'error').mockImplementation(() => {})
      try {
        await vi.waitFor(() => expect(told).toEqual(['join Ana', 'join Bob']), { timeout: 10_000 })
        at.subscriber.to('')
        await failOver()
        await join('Cid')
        at.subscriber.to(at.host)
        await vi.waitFor(() => expect(told.slice(2)).toEqual(['join Cid', 'leave Bob']), { timeout: 10_000 })
      } finally {
        await Room.close(id)
        errors.mockRestore()
        at.admin.disconnect()
      }
    }, 60_000)

    for (const { name, before, meanwhile, closes } of LOSSY_TRACKS) {
      it(`${store.name}: a failover took back a lossy message of a track ${name}`, async () => {
        const at = await rows.reached(store)
        const id = `outage-${i}-lossy-${before}-${meanwhile}`
        const room = await Room.create(id)
        const closedWith: unknown[] = []
        const got: unknown[] = []
        room.onClose((err) => void closedWith.push(err?.name))
        room.subscribe((data) => void got.push(data), { track: 'cursor' })
        const member = await Room.join(id)
        const send = (data: string, lossy: boolean) => member.publish(data, { track: 'cursor', lossy })
        const sent = ['one', 'two']
        if (before) {
          sent.unshift('normal')
          await send('normal', false)
          // As once their time is over.
          await at.admin.del(await at.admin.keys(`*{${id}}*kept*`))
        }
        await send('one', true)
        const failOver = await failover(at.admin, id)
        await send('two', true)
        const errors = vi.spyOn(console, 'error').mockImplementation(() => {})
        try {
          await vi.waitFor(() => expect(got).toEqual(sent), { timeout: 10_000 })
          at.subscriber.to('')
          await failOver()
          config.broadcast.maxMemory = 0
          await send('three', !meanwhile)
          const read = beforeThe(REDIS_COMMANDS.keptAfter, async () => {})
          at.subscriber.to(at.host)
          await read
          await send('four', true)
          if (closes) await vi.waitFor(() => expect(closedWith).toEqual(['NetworkError']), { timeout: 10_000 })
          else
            await vi.waitFor(() => expect({ got, closedWith }).toEqual({ got: [...sent, 'four'], closedWith: [] }), {
              timeout: 10_000,
            })
        } finally {
          config.broadcast = {}
          await Room.close(id)
          errors.mockRestore()
          at.admin.disconnect()
        }
      }, 60_000)
    }

    it(`${store.name}: a join arrives after a read that found the person gone: the view tells nothing`, async () => {
      const at = await rows.reached(store)
      const id = `outage-${i}-late`
      const room = await Room.create(id)
      const told = heard(room)
      await Room.join(id, { identity: 'host', meta: { name: 'Host' } })
      await vi.waitFor(() => expect(told).toEqual(['join Host']), { timeout: 10_000 })
      try {
        at.subscriber.hold('toClient')
        await atAnotherServer(
          at.host,
          id,
          `const visitor = await Room.join(id, { meta: { name: 'Visitor' } })
await visitor.leave()`,
        )
        // A refused join reads who is there.
        expect(await room.join({ identity: 'host', unique: 'reject' })).toBeNull()
        await Room.publish(id, 'after')
        at.subscriber.flow('toClient')
        await vi.waitFor(() => expect(told).toContain('after from undefined'), { timeout: 10_000 })
        expect(told).toEqual(['join Host', 'after from undefined'])
      } finally {
        await Room.close(id)
        at.admin.disconnect()
      }
    }, 60_000)

    it(`${store.name}: a view that only follows its room's changes gets a meta change made meanwhile once it is back`, async () => {
      const at = await rows.reached(store)
      const id = `outage-${i}-quiet`
      await Room.create(id)
      const view = await Room.getOrCreate(id)
      const topics: unknown[] = []
      const stop = view.onChange(() => topics.push(view.snapshot().meta.topic))
      await Room.setMeta(id, { topic: 'before' })
      await vi.waitFor(() => expect(topics).toContain('before'), { timeout: 10_000 })

      const reports: string[] = []
      const errors = vi.spyOn(console, 'error').mockImplementation((error) => void reports.push(String(error)))
      try {
        at.subscriber.to('')
        await vi.waitFor(() => expect(reports).not.toEqual([]), { timeout: 10_000 })
        await Room.setMeta(id, { topic: 'after' })
        expect(view.snapshot().meta.topic).toBe('before')
        // Nothing else is written to the room or read from it: the view's recovery alone brings the change.
        at.subscriber.to(at.host)
        await vi.waitFor(() => expect(topics).toContain('after'), { timeout: 10_000 })
      } finally {
        stop()
        errors.mockRestore()
        await Room.close(id)
        at.admin.disconnect()
      }
    }, 60_000)

    it(`${store.name}: a view first followed meanwhile shows who joined, who left and the metadata changed before its lanes delivered`, async () => {
      const at = await rows.reached(store)
      const id = `outage-${i}-opened`
      await Room.create(id, { meta: { topic: 'before' } })
      const first = await joinedByAnotherServer(at.host, id)
      const view = await Room.getOrCreate(id)
      const errors = vi.spyOn(console, 'error').mockImplementation(() => {})
      try {
        at.subscriber.to('')
        const stop = view.onChange(() => {})
        // What a follower reads as it starts is read before the changes.
        await sleep(500)
        const second = (
          await atAnotherServer(
            at.host,
            id,
            `await Room.setMeta(id, { topic: 'after' })
await Room.removeParticipant(id, { id: '${first}' })
console.log((await Room.join(id)).id)`,
          )
        ).at(-1)
        at.subscriber.to(at.host)
        const shown = () => ({ topic: view.meta.topic, people: view.getParticipants().map((each) => each.id) })
        await vi.waitFor(() => expect(shown()).toEqual({ topic: 'after', people: [second] }), { timeout: 10_000 })
        stop()
      } finally {
        errors.mockRestore()
        await Room.close(id)
        at.admin.disconnect()
      }
    }, 60_000)

    it(`${store.name}: the room closes while a view subscribes to a track: no lane is reported closed`, async () => {
      const { admin } = await rows.reached(store)
      const logged = vi.spyOn(console, 'error').mockImplementation(() => {})
      const id = `closed-subscribing-${i}`
      const room = await Room.create(id)
      // It keeps the connection open once the room's subscriptions ended.
      const other = Broadcast.subscribe(id, () => {})
      await other.opened
      const closed = beforeThe(REDIS_COMMANDS.trackLanes, () => Room.close(id))
      room.subscribeBinary(() => {}, { track: 'cam' })
      await closed
      // It is subscribed on that connection after all the ended one still asked for.
      const last = Broadcast.subscribe(`${id}-last`, () => {})
      await last.opened
      const reports = logged.mock.calls.flat().map(String)
      other()
      last()
      logged.mockRestore()
      admin.disconnect()

      expect(reports).toEqual([])
    }, 60_000)

    it(`${store.name}: its server's lease lapsed meanwhile: a server that has just started sees its participant, who stays`, async () => {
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
        const opened = await atAnotherServer(
          at.host,
          id,
          'console.log((await Room.get(id)).getParticipants().map((participant) => participant.id).join())',
        )
        const lastCall = await at.admin.hget(lapses, lease)
        at.subscriber.to(at.host)
        await vi.waitFor(async () => expect(await at.admin.hget(lapses, lease)).not.toBe(lastCall), { timeout: 10_000 })
        const listed = (await Room.getParticipants(id)).map((each) => each.id)
        expect({ opened, listed }).toEqual({ opened: [member.id], listed: [member.id] })
      } finally {
        errors.mockRestore()
        await Room.close(id)
        at.admin.disconnect()
      }
    }, 60_000)
  }
})

// Hold replies until the subscriber sees even the large frame. A short command timeout would retry it sooner.
describe.runIf(runs)('a broadcast whose command connection drops', () => {
  for (const [i, store] of STORES.entries()) {
    it(`${store.name}: a room call waits only until reconnectTimeout for a store that connects but isn't ready`, async () => {
      const { command, admin, host } = await rows.reached(store)
      onTestFinished(() => {
        config.broadcast = {}
        command.flow('toClient')
        admin.disconnect()
      })
      await Room.create(`unready-${i}`)
      config.broadcast = { reconnectTimeout: 500 }
      command.hold('toClient')
      command.to(host)
      await command.until(() => command.waiting('toClient'))
      await expect(Room.get(`unready-${i}`)).rejects.toMatchObject({ code: 'unreachable' })
      await expect(Room.publish(`unready-${i}`, 'hello')).rejects.toMatchObject({ code: 'unreachable' })
    }, 20_000)

    it(`${store.name}: a publish whose answer is lost after it ran reaches subscribers once`, async () => {
      const { command, admin, host } = await rows.reached(store)
      const logged = vi.spyOn(console, 'error').mockImplementation(() => {})
      const key = `lost-answer-${i}`
      const received: { message: unknown; seq: number }[] = []
      const subscription = Broadcast.subscribe(key, (message, { seq }) => void received.push({ message, seq }))
      onTestFinished(() => {
        command.flow('toClient')
        subscription()
        logged.mockRestore()
        admin.disconnect()
      })
      await subscription.opened
      command.hold('toClient')
      const publish = Broadcast.publish(key, 'lost')
      await vi.waitFor(() => expect(received).toHaveLength(1), { timeout: 10_000 })
      command.to(host)
      command.flow('toClient')
      const lost = await publish
      const after = await Broadcast.publish(key, 'after')
      command.hold('toClient')
      // One too large to be kept takes the kept ones with it.
      const large = 'x'.repeat(5_000_000)
      const unanswered = ['forgotten', large].map(async (message) => Broadcast.publish(key, message))
      await vi.waitFor(() => expect(received).toHaveLength(4), { timeout: 10_000 })
      command.to(host)
      command.flow('toClient')
      const outcomes = await Promise.all(unanswered)
      const { seq } = await Broadcast.publish(key, 'last')
      await vi.waitFor(() => expect(received.at(-1)).toEqual({ message: 'last', seq }), { timeout: 10_000 })

      // Redis no longer keeps these two, so they went out again: the subscriber got each once.
      const answered = { key, seq: expect.any(Number), timestamp: expect.any(Number) }
      expect(outcomes).toEqual([answered, answered])
      expect(received).toEqual([
        { message: 'lost', seq: lost.seq },
        { message: 'after', seq: after.seq },
        { message: 'forgotten', seq: lost.seq + 2 },
        { message: large, seq: lost.seq + 3 },
        { message: 'last', seq },
      ])
    }, 60_000)
  }
})

// A broadcast whose subscriber connection is down: what subscribes meanwhile waits until it is back, while what took
// effect before stays so and gets what it missed.
describe.runIf(runs)("a broadcast's subscriber connection that is down a moment", () => {
  for (const [i, store] of STORES.entries()) {
    it(`${store.name}: a subscription made meanwhile takes effect once it is back, and one that took effect stays so and gets what it missed`, async () => {
      const at = await rows.reached(store)
      const key = `outage-broadcast-${i}`
      const channel = new BroadcastChannel<string>({ key })
      // The page the channel is returned to, whose wants a call or its wire applies.
      const page = channel
      if (!('_onPageSubscription' in page) || typeof page._onPageSubscription !== 'function')
        throw new Error('the channel takes no page subscription')
      const received: string[] = []
      const first = channel.subscribe((message) => void received.push(message))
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
        const meanwhile = 'x'.repeat(3_000_000)
        await Broadcast.publish(key, meanwhile)
        expect(settled.sort()).toEqual(['first', 'pageBinary'])

        at.subscriber.to(at.host)
        await vi.waitFor(() => expect(settled.sort()).toEqual(['first', 'fresh', 'later', 'pageBinary', 'pageText']), {
          timeout: 10_000,
        })
        await channel.publish('after')
        await vi.waitFor(() => expect(received).toEqual([meanwhile, 'after']), { timeout: 10_000 })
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
