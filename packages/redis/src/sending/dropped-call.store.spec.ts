import type { Redis } from 'ioredis'
import { afterAll, afterEach, describe, expect, it, vi } from 'vitest'
import { Broadcast } from 'telefunc'
import { close } from 'telefunc/client'
import { Room } from '@telefunc/room'
import { getRoomPlane } from '@telefunc/room/backend'
import { atPage } from '../../test/page.js'
import { changedKeys, endReached, reached, runs, snapshot, STORES } from '../../test/stores.js'
import { REDIS_COMMANDS, type RedisCommand } from '../commands/commands.js'
import { RedisConnection } from '../connection/RedisConnection.js'
import { RedisRoomDriver } from '../RedisRoomDriver.js'

afterAll(() => endReached())
afterEach(() => {
  vi.restoreAllMocks()
})

type Call = {
  name: string
  before?: (id: string) => Promise<unknown>
  call: (id: string) => Promise<unknown>
  check: (id: string) => Promise<void>
}

const CALLS: readonly Call[] = [
  {
    name: 'Room.create()',
    call: (id) => Room.create(id),
    async check(id) {
      expect((await Room.get(id))?.id).toBe(id)
    },
  },
  {
    name: 'Room.setMeta()',
    before: (id) => Room.create(id),
    call: (id) => Room.setMeta(id, { topic: 'new' }),
    async check(id) {
      expect((await Room.get(id))?.meta.topic).toBe('new')
    },
  },
  {
    name: 'Room.close()',
    before: (id) => Room.create(id),
    call: (id) => Room.close(id),
    async check(id) {
      expect(await getRoomPlane().direct.reads.readHead(id)).toMatchObject({ state: 'closed', currentInc: null })
    },
  },
]

/** Subscribes `receive` to `id`, and gives its publish. */
type Publishing = {
  name: string
  open: (id: string, receive: (text: unknown) => void) => Promise<(text: string) => Promise<{ seq: number }>>
}

const PUBLISHES: readonly Publishing[] = [
  {
    name: 'Broadcast.publish()',
    open: async (id, receive) => {
      await Broadcast.subscribe(id, receive).opened
      return async (text) => Broadcast.publish(id, text)
    },
  },
  {
    name: 'Room.publish()',
    open: async (id, receive) => {
      const room = await Room.create(id)
      room.subscribe(receive)
      return (text) => Room.publish(id, text)
    },
  },
]

function told(error: unknown) {
  if (!(error instanceof Error)) return { value: typeof error }
  return {
    name: error.name,
    code: 'code' in error ? String(error.code) : 'none',
    uncertain: error.message.includes('The call may have taken effect:'),
  }
}

/** Whether the store holds a client's command, as it holds a write while its writes are paused. */
async function holdsACommand(admin: Redis): Promise<boolean> {
  const info = String(await admin.call('INFO', 'clients'))
  return Number(/blocked_clients:(\d+)/.exec(info)?.[1]) > 0
}

/** Runs the backend's commands as they come, but the first one that `drops` picks: before it is sent, `drop` runs. */
function droppingAt(
  drops: (command: RedisCommand<never, unknown>) => boolean,
  drop: (connection: RedisConnection) => Promise<unknown>,
) {
  const { run } = RedisConnection.prototype
  let armed = true
  vi.spyOn(RedisConnection.prototype, 'run').mockImplementation(async function <Input, Output>(
    this: RedisConnection,
    command: RedisCommand<Input, Output>,
    input: Input,
  ): Promise<Output> {
    if (!armed || !drops(command)) return await run.bind(this)(command, input)
    armed = false
    await drop(this)
    return await run.bind(this)(command, input)
  })
}

describe.runIf(runs)('a call whose connection to the store drops', () => {
  for (const [i, store] of STORES.entries()) {
    for (const [c, { name, before, call, check }] of CALLS.entries()) {
      it(`${store.name}: ${name} recovers when disconnected before its first command`, async () => {
        const admin = await reached(store)
        const id = `dropped-first-${i}-${c}`
        await before?.(id)
        droppingAt(
          () => true,
          async (connection) => connection.client.disconnect(true),
        )
        await call(id)
        vi.restoreAllMocks()
        admin.disconnect()

        await check(id)
      }, 60_000)

      it(`${store.name}: ${name} dropped while its first write waits at the store may have run`, async () => {
        const admin = await reached(store)
        const id = `dropped-write-${i}-${c}`
        await before?.(id)
        const held = await snapshot(admin)
        let heldAtTheStore = false
        // The write is sent while the store holds every write; the store drops the app's connections while it holds it.
        droppingAt(
          (command) => command.writes === 'call',
          async () => {
            await admin.call('CLIENT', 'PAUSE', '30000', 'WRITE')
          },
        )
        const calling = call(id).then(() => 'resolved', told)
        for (let tries = 0; tries < 2_000 && !heldAtTheStore; tries++) heldAtTheStore = await holdsACommand(admin)
        await admin.call('CLIENT', 'KILL', 'USER', 'telefunc')
        await admin.call('CLIENT', 'UNPAUSE')
        const refused = await calling
        vi.restoreAllMocks()
        const changed = changedKeys(held, await snapshot(admin))
        admin.disconnect()

        expect({ heldAtTheStore, refused, changed }).toEqual({
          heldAtTheStore: true,
          refused: { name: 'BackendError', code: 'unreachable', uncertain: true },
          changed: [],
        })
      }, 60_000)
    }
  }
})

describe.runIf(runs)('a publish whose connection to the store drops', () => {
  for (const [i, store] of STORES.entries()) {
    for (const [p, { name, open }] of PUBLISHES.entries()) {
      for (const point of ['before it is sent', 'while it waits at the store']) {
        it(`${store.name}: ${name} dropped ${point} goes out once the store is back, once and in its order`, async () => {
          const admin = await reached(store)
          const received: unknown[] = []
          const publish = await open(`dropped-publish-${i}-${p}-${point.length}`, (text) => received.push(text))
          const logged = vi.spyOn(console, 'error').mockImplementation(() => {})
          const { seq } = await publish('before')
          let meanwhile: Promise<{ seq: number }>[]
          if (point === 'before it is sent') {
            droppingAt(
              ({ writes }) => writes === 'message',
              async (connection) => connection.client.disconnect(true),
            )
            meanwhile = [publish('first'), publish('second')]
          } else {
            await admin.call('CLIENT', 'PAUSE', '30000', 'WRITE')
            meanwhile = [publish('first'), publish('second')]
            await vi.waitFor(async () => expect(await holdsACommand(admin)).toBe(true), { timeout: 10_000 })
            await admin.call('CLIENT', 'KILL', 'USER', 'telefunc')
            await admin.call('CLIENT', 'UNPAUSE')
          }
          const seqs = (await Promise.all([...meanwhile, publish('after')])).map((published) => published.seq - seq)
          await vi.waitFor(() => expect(received).toContain('after'), { timeout: 10_000 })
          logged.mockRestore()
          admin.disconnect()

          expect({ seqs, received }).toEqual({ seqs: [1, 2, 3], received: ['before', 'first', 'second', 'after'] })
        }, 60_000)
      }
    }
  }
})

describe.runIf(runs)("work that nobody waits for, when the server's connection to the store drops", () => {
  for (const [i, store] of STORES.entries()) {
    it(`${store.name}: a new subscriber still gets the message that was kept for it`, async () => {
      const admin = await reached(store)
      const id = `dropped-kept-${i}`
      const room = await Room.create(id)
      const me = await room.join()
      await me.publish('kept', { retain: true })
      const received: unknown[] = []
      const { readRetained } = RedisRoomDriver.prototype
      const reads = vi.spyOn(RedisRoomDriver.prototype, 'readRetained')
      reads.mockImplementationOnce(async function (this: RedisRoomDriver, ...args) {
        await admin.call('CLIENT', 'KILL', 'USER', 'telefunc')
        return await readRetained.apply(this, args)
      })
      room.subscribe((text) => received.push(text))
      await vi.waitFor(() => expect(received).toEqual(['kept']), { timeout: 10_000 })
      await Room.close(id)
      admin.disconnect()
    }, 20_000)

    it(`${store.name}: someone who closes the page leaves the room at once`, async () => {
      const admin = await reached(store)
      const id = `dropped-page-${i}`
      const room = await Room.create(id)
      const me = await atPage(await room.join())
      droppingAt(
        (command) => Object.is(command, REDIS_COMMANDS.operation),
        async (connection) => connection.client.disconnect(true),
      )
      await close(me)
      await vi.waitFor(async () => expect(await Room.getParticipants(id)).toEqual([]), { timeout: 10_000 })
      await Room.close(id)
      admin.disconnect()
    }, 20_000)

    it(`${store.name}: a reply arrives although the store never said that it was kept`, async () => {
      const admin = await reached(store)
      const id = `dropped-reply-${i}`
      const room = await Room.create(id)
      const [ana, bob] = [await room.join(), await room.join()]
      bob.listen((question) => `${question}!`)
      droppingAt(
        (command) => command.writes === 'call',
        async () => {
          await admin.call('CLIENT', 'PAUSE', '30000', 'WRITE')
        },
      )
      const reply = ana.send(bob.id, 'hello', { ack: true })
      await vi.waitFor(async () => expect(await holdsACommand(admin)).toBe(true), { timeout: 10_000 })
      await admin.call('CLIENT', 'KILL', 'USER', 'telefunc')
      await admin.call('CLIENT', 'UNPAUSE')
      expect(await reply).toBe('hello!')
      await Room.close(id)
      admin.disconnect()
    }, 20_000)
  }
})
