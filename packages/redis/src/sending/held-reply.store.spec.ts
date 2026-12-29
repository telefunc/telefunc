// What a call and a subscription are told when the store holds its reply, on Redis and Valkey, through an app client
// whose `commandTimeout` is 400 ms. The store holds every write and script (`CLIENT PAUSE ... WRITE`), or every command
// (`... ALL`), for 2 s. - A publish is answered once the store is, and went out once; so is one whose answer was lost
// with its connection after it ran. One the store no longer keeps, or whose key's new subscription is refused
// meanwhile, is told it may have run. - One the store answers with BUSY is refused. - While the store is away, a
// lossy publish and one past `maxMemory` are refused at once, and the others after `reconnectTimeout`, which doesn't
// limit the wait for a new subscription. - A read fails at the deadline and changed nothing. - A subscription whose
// start read the store holds reads it again, and is ready once the store answers. - A binary publish made with the
// key's first binary subscription, while a publish of the key waits for its reply, reaches it.
import { setTimeout as sleep } from 'node:timers/promises'
import type { Redis } from 'ioredis'
import { afterAll, afterEach, describe, expect, it, vi } from 'vitest'
import { Broadcast, config } from 'telefunc'
import { Room } from '@telefunc/room'
import { standaloneRows } from '../../test/endpoints.js'
import { runs, STORES } from '../../test/stores.js'

const PAUSE_MS = 2_000
const HELD = "didn't answer a command of Telefunc's Redis backend within 400 ms"

const rows = standaloneRows({ commandTimeout: 400 })
afterAll(() => rows.end())
afterEach(() => {
  config.broadcast = {}
})

function told(error: unknown) {
  if (!(error instanceof Error)) return { value: typeof error }
  return {
    name: error.name,
    code: 'code' in error ? String(error.code) : 'none',
    outcome: 'outcome' in error ? String(error.outcome) : 'none',
    held: error.message.includes(HELD),
  }
}

/** How a call settled, and whether it did before the store answers again. */
async function whilePaused(admin: Redis, mode: 'WRITE' | 'ALL', call: () => Promise<unknown>) {
  await admin.call('CLIENT', 'PAUSE', String(PAUSE_MS), mode)
  const started = performance.now()
  const settled = await call().then(() => 'resolved', told)
  const beforeTheStoreAnswers = performance.now() - started < PAUSE_MS
  await admin.call('CLIENT', 'UNPAUSE')
  return { settled, beforeTheStoreAnswers }
}

describe.runIf(runs)('a call or a subscription whose reply the store holds', () => {
  for (const [i, store] of STORES.entries()) {
    it(`${store.name}: a publish the store holds past the client's commandTimeout goes out once`, async () => {
      const { admin } = await rows.reached(store)
      const logged = vi.spyOn(console, 'error').mockImplementation(() => {})
      const key = `held-publish-${i}`
      const { seq } = await Broadcast.publish(key, 'before')
      await admin.call('CLIENT', 'PAUSE', String(PAUSE_MS), 'WRITE')
      const held = await Broadcast.publish(key, 'held')
      const after = await Broadcast.publish(key, 'after')
      logged.mockRestore()
      admin.disconnect()

      expect([held.seq, after.seq]).toEqual([seq + 1, seq + 2])
    }, 60_000)

    it(`${store.name}: a publish whose answer is lost after it ran went out once, and is answered with its place while the store keeps it`, async () => {
      const { command, admin, host } = await rows.reached(store)
      const logged = vi.spyOn(console, 'error').mockImplementation(() => {})
      const key = `lost-answer-${i}`
      const received: { message: unknown; seq: number }[] = []
      const subscription = Broadcast.subscribe(key, (message, { seq }) => void received.push({ message, seq }))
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
      const large = 'x'.repeat(3_000_000)
      const unanswered = ['forgotten', large].map(async (message) => Broadcast.publish(key, message))
      await vi.waitFor(() => expect(received).toHaveLength(4), { timeout: 10_000 })
      command.to(host)
      command.flow('toClient')
      const outcomes = await Promise.all(unanswered.map((publish) => publish.catch(told)))
      const { seq } = await Broadcast.publish(key, 'last')
      await vi.waitFor(() => expect(received.at(-1)).toEqual({ message: 'last', seq }), { timeout: 10_000 })
      subscription()
      logged.mockRestore()
      admin.disconnect()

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

    it(`${store.name}: a publish whose answer is lost after it ran, before a new subscription of its key is refused, may have run`, async () => {
      const { command, subscriber, admin, host } = await rows.reached(store)
      const logged = vi.spyOn(console, 'error').mockImplementation(() => {})
      const key = `lost-refused-${i}`
      await Broadcast.publish(key, 'before')
      command.hold('toClient')
      const lost = Promise.resolve(Broadcast.publish(key, 'lost')).catch(told)
      await command.until(() => command.waiting('toClient'))
      command.to('')
      await admin.call('ACL', 'SETUSER', 'telefunc', '-subscribe')
      subscriber.hold('toStore')
      const subscription = Broadcast.subscribe(key, () => {})
      const opened = subscription.opened.catch(told)
      await vi.waitFor(() => expect(Room.get(key)).rejects.toThrow())
      // Past the first wait of the lost one's retry, so it goes on as soon as the store is back.
      await sleep(100)
      command.flow('toClient')
      command.to(host)
      // Once another key's publish is answered, the lost one waits for the subscription.
      await Broadcast.publish(`${key}-other`, 'answered')
      subscriber.flow('toStore')
      const outcomes = { lost: await lost, opened: await opened }
      subscription()
      logged.mockRestore()
      admin.disconnect()

      expect(outcomes).toMatchObject({
        lost: { name: 'BackendError', outcome: 'may-have-run' },
        opened: { name: 'BackendError', code: 'denied' },
      })
    }, 60_000)

    it(`${store.name}: a publish the store refuses while a script keeps it busy didn't run`, async () => {
      const { admin } = await rows.reached(store)
      const other = admin.duplicate()
      await other.ping()
      await admin.call('CONFIG', 'SET', 'lua-time-limit', '10')
      const script = admin.call('EVAL', 'while true do end', '0').catch(() => {})
      await vi.waitFor(async () => expect(await other.ping().catch(String)).toContain('BUSY'), { timeout: 10_000 })
      const refused = await Promise.resolve(Broadcast.publish(`busy-${i}`, 'refused')).catch(told)
      await other.call('SCRIPT', 'KILL')
      await script
      other.disconnect()
      admin.disconnect()

      expect(refused).toEqual({ name: 'BackendError', code: 'unavailable', outcome: 'not-run', held: false })
    }, 60_000)

    it(`${store.name}: a publish made while the store is away goes out only within the limits`, async () => {
      const { command, admin, host } = await rows.reached(store)
      const logged = vi.spyOn(console, 'error').mockImplementation(() => {})
      const key = `limits-${i}`
      const received: unknown[] = []
      const subscription = Broadcast.subscribe(key, (message) => void received.push(message))
      await subscription.opened
      command.to('')
      await vi.waitFor(() => expect(Room.get(key)).rejects.toThrow())
      config.broadcast = { reconnectTimeout: 1_000, maxMemory: 30_000 }
      const refused: [message: string, unknown][] = []
      const publish = async (message: string, options?: { lossy: true }) => {
        await Promise.resolve(Broadcast.publish(key, message, options)).catch((error: unknown) => {
          refused.push([message, told(error)])
        })
      }
      // Three of them fit: each counts as its bytes and 8 KB.
      const lossy = publish('lossy', { lossy: true })
      const waiting = [publish('first'), publish('second')]
      await Promise.all([lossy, publish('past maxMemory')])
      // Those refused together with one of these two are in by then.
      await sleep(0)
      const atOnce = Object.fromEntries(refused.splice(0))
      await Promise.all(waiting)
      command.to(host)
      config.broadcast = { reconnectTimeout: 0 }
      await vi.waitFor(() => Broadcast.publish(key, 'after'), { timeout: 10_000 })
      await vi.waitFor(() => expect(received).toHaveLength(1), { timeout: 10_000 })
      // Its own new subscription is waited for all the same.
      const newSubscription = Broadcast.subscribe(`${key}-new`, (message) => void received.push(message))
      await Broadcast.publish(`${key}-new`, 'new')
      await vi.waitFor(() => expect(received).toHaveLength(2), { timeout: 10_000 })
      subscription()
      newSubscription()
      logged.mockRestore()
      admin.disconnect()

      const unreachable = { name: 'BackendError', code: 'unreachable', outcome: 'not-run', held: false }
      expect(atOnce).toEqual({
        lossy: unreachable,
        'past maxMemory': { name: 'ChannelOverflowError', code: 'none', outcome: 'none', held: false },
      })
      expect(refused).toEqual([
        ['first', unreachable],
        ['second', unreachable],
      ])
      expect(received).toEqual(['after', 'new'])
    }, 60_000)

    it(`${store.name}: a read fails at the client's commandTimeout, and changed nothing`, async () => {
      const { admin } = await rows.reached(store)
      const read = await whilePaused(admin, 'ALL', () => Room.get(`held-read-${i}`))
      admin.disconnect()

      expect(read).toEqual({
        settled: { name: 'BackendError', code: 'unreachable', outcome: 'not-run', held: true },
        beforeTheStoreAnswers: true,
      })
    }, 60_000)

    it(`${store.name}: a subscription whose start read is held reads it again, and is ready once the store answers`, async () => {
      const { admin } = await rows.reached(store)
      const reports: unknown[] = []
      const logged = vi.spyOn(console, 'error').mockImplementation((error) => void reports.push(error))
      const key = `held-start-${i}`
      const received: unknown[] = []
      await admin.call('CLIENT', 'PAUSE', String(PAUSE_MS), 'WRITE')
      const subscription = Broadcast.subscribe(key, (message) => void received.push(message))
      try {
        await subscription.opened
        await Broadcast.publish(key, 'after')
        await vi.waitFor(() => expect(received).toEqual(['after']), { timeout: 10_000 })
      } finally {
        subscription()
        logged.mockRestore()
        admin.disconnect()
      }

      // The start read sets the key's mark where none is, so it may have run.
      expect(reports.map(told)).toEqual([
        { name: 'BackendError', code: 'unreachable', outcome: 'may-have-run', held: true },
      ])
    }, 60_000)

    for (const between of [[], ['B']]) {
      const behind = between.length === 0 ? 'right after' : 'after a second publish of the key, behind'
      it(`${store.name}: a binary publish made with the key's first binary subscription, ${behind} a publish of the key that awaits its reply, reaches it`, async () => {
        const { command, subscriber, admin } = await rows.reached(store)
        admin.disconnect()
        const key = `held-new-${i}-${between.length}`
        const heard = new Map(['A', 'B', 'control'].map((message) => [message, Promise.withResolvers<void>()]))
        const binary: string[] = []
        const text = Broadcast.subscribe(key, (message) => heard.get(String(message))?.resolve())
        const publishes: unknown[] = [Broadcast.publish(key, 'A')]
        // A waits for the new text subscription and goes in the turn it is ready, so its reply is held.
        await text.opened
        command.hold('toClient')
        await heard.get('A')?.promise
        // The binary subscription's SUBSCRIBE waits at the forwarder: a publish that reaches the store first is lost.
        subscriber.hold('toStore')
        for (const message of between) publishes.push(Broadcast.publish(key, message))
        const binarySubscription = Broadcast.subscribeBinary(key, (bytes) => {
          const message = new TextDecoder().decode(bytes)
          binary.push(message)
          heard.get(message)?.resolve()
        })
        publishes.push(Broadcast.publishBinary(key, new TextEncoder().encode('C')))
        await subscriber.until(() => subscriber.waiting('toStore'))
        for (const message of between) await heard.get(message)?.promise
        subscriber.flow('toStore')
        command.flow('toClient')
        await Promise.all([...publishes, binarySubscription.opened])
        await Broadcast.publishBinary(key, new TextEncoder().encode('control'))
        await heard.get('control')?.promise
        text()
        binarySubscription()

        expect(binary).toEqual(['C', 'control'])
      }, 60_000)
    }
  }
})
