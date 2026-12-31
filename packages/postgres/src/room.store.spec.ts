import { address, docker, start } from '../test/setup.js'
import { config } from 'telefunc'
import { forwarder } from '../../redis/test/forwarder.js'
import { expect, inject, it, vi } from 'vitest'
import {
  getRoomPlane,
  MemoryRoomDriver,
  ROOM_PLANE,
  type LaneId,
  type RoomDriver,
  type RoomPlaneKit,
} from '@telefunc/room/backend'
import { installBackend, MemoryBackend, servePlane } from 'telefunc/__internal'
import { backend, pool, ready, stores } from '../test/stores.js'
import { PostgresRoomDriver } from './PostgresRoomDriver.js'

function kitOfRoom(): RoomPlaneKit {
  let supplied: RoomPlaneKit | undefined
  const plane = servePlane(ROOM_PLANE, (kit) => {
    supplied = kit
    return new MemoryRoomDriver()
  })
  installBackend(() => Object.assign(new MemoryBackend(), { planes: [plane] }), ['reference'])
  getRoomPlane()
  if (!supplied) throw new Error('Room did not request its plane')
  return supplied
}

const kit = kitOfRoom()
const member = 'me'
const track = '音'
const binary = { kind: 'binary', member, track } as const
const lanes: LaneId[] = [binary, { kind: 'semantic' }, { kind: 'inbox', member }, { kind: 'control' }]
const beside = { of: 'member:', reference: 'ref:', target: 'lease:' }
const bytes = new TextEncoder()
const key = 'member:me'
const payload = bytes.encode('one')

for (const { host, version } of stores) {
  it(`Postgres ${version} agrees with the memory driver on the same sequence of calls`, async () => {
    const driver = new PostgresRoomDriver(backend(pool(host)), kit)
    const id = "room:%_'🐦"
    const inc = crypto.randomUUID()
    const expected = await exercise(new MemoryRoomDriver(), id, inc)
    const actual = await exercise(driver, id, inc)
    expect(actual.answers).toEqual(expected.answers)
    await vi.waitFor(() => expect(actual.heard).toEqual(expected.heard), 5000)
  })

  it(`Postgres ${version} sends waiting publishes with different deadlines in one statement`, async () => {
    const server = backend(pool(host))
    const driver = new PostgresRoomDriver(server, kit)
    const roomId = crypto.randomUUID()
    const inc = crypto.randomUUID()
    const head = { rev: inc, currentInc: inc, state: 'open' as const, config: payload }
    await driver.compareExchangeHead(roomId, { form: 'absent' }, { head })
    const query = vi.spyOn(server.connection, 'query')
    const until = performance.now() + 5000
    const sends = Array.from({ length: 50 }, (_, i) =>
      driver.commitLane({ roomId, inc, lane: binary }, payload, {}, until + i),
    )
    const answers = await Promise.all(sends)
    expect(answers.every((answer) => answer.kind === 'accepted')).toBe(true)
    expect(query).toHaveBeenCalledTimes(1)
  })

  it(`Postgres ${version} applies only one conflicting write and hands a binary commit to each holder once`, async () => {
    const app = pool(host)
    const driver = new PostgresRoomDriver(backend(app), kit)
    const other = new PostgresRoomDriver(backend(app), kit)
    const roomId = crypto.randomUUID()
    const inc = crypto.randomUUID()
    const head = { rev: inc, currentInc: inc, state: 'open' as const, config: payload }
    const writes = await Promise.all(
      [driver, other].map((server) => server.compareExchangeHead(roomId, { form: 'absent' }, { head })),
    )
    expect(writes.map((write) => write.kind).sort()).toEqual(['committed', 'conflict'])
    const got: string[] = []
    const covers = [binary, { kind: 'binary-all', member }, { kind: 'binary-track', track }] as const
    const attempts = covers.map((lane) =>
      driver.subscribe({ roomId, inc, lane }, { deliver: () => got.push('here') }, 'here'),
    )
    attempts.push(driver.subscribe({ roomId, inc, lane: binary }, { deliver: () => got.push('there') }, 'there'))
    await Promise.all(attempts.map(ready))
    await other.commitLane({ roomId, inc, lane: binary }, payload)
    await vi.waitFor(() => expect(got.sort()).toEqual(['here', 'there']))
    await Promise.all(attempts.map((a) => a.unsubscribe()))
  })
}

it('ends an idle subscription when the room lapses and collects its cells', async () => {
  const store = stores[0]
  if (!store) throw new Error('No database')
  const admin = pool(store.host)
  const driver = new PostgresRoomDriver(backend(admin), kit)
  const roomId = crypto.randomUUID()
  const inc = crypto.randomUUID()
  const head = { rev: inc, currentInc: inc, state: 'open' as const, config: payload }
  await driver.compareExchangeHead(roomId, { form: 'absent' }, { head, ttlMs: 1000 })
  const sub = driver.subscribe({ roomId, inc, lane: binary }, { deliver() {} }, 'page')
  await ready(sub)
  await driver.compareExchangeCells(roomId, inc, { mutations: [{ key, bytes: payload }], expect: [], counts: [] })
  await vi.waitFor(() => expect(sub.state()).toBe('closed'), 5000)
  expect(await driver.readHead(roomId)).toBeNull()
  expect((await admin.query('select from telefunc.cells where inc = $1', [inc])).rowCount).toBe(0)
})

it('replays through a restart, reports a crash gap and keeps the room', async () => {
  const { id, host } = await start(inject('postgresRun'), '18')
  const proxy = await forwarder()
  const route = { key: 'crash', kind: 'text' } as const
  const received: unknown[] = []
  config.broadcast = { onDeliveryLost: () => received.push('gap') }
  try {
    proxy.to(host, 5432)
    const receiver = backend(pool('127.0.0.1', proxy.port))
    const sub = receiver.subscribe(route, { deliver: (value) => received.push(value) }, 'page')
    await ready(sub)
    proxy.to('')
    await vi.waitFor(() => expect(sub.state()).toBe('away'))
    const server = backend(pool(host))
    const room = new PostgresRoomDriver(server, kit)
    const head = { rev: 'start', currentInc: 'here', state: 'open' as const, config: payload }
    await room.compareExchangeHead('room', { form: 'absent' }, { head })
    await server.publish(route, 'early')
    docker('restart', id)
    const restarted = await address(id)
    proxy.to(restarted, 5432)
    await vi.waitFor(() => expect(received).toEqual(['early']), 5000)
    proxy.to('')
    await vi.waitFor(() => expect(sub.state()).toBe('away'))
    const database = pool(restarted)
    database.on('error', () => {})
    const missing = await backend(database).publish(route, 'missing')
    await database.query('checkpoint')
    docker('kill', '--signal', 'KILL', id)
    docker('start', id)
    const recovered = await address(id)
    const admin = pool(recovered)
    expect((await admin.query('select from telefunc.messages')).rowCount).toBe(0)
    const sender = backend(admin)
    expect(await new PostgresRoomDriver(sender, kit).readHead('room')).toEqual(head)
    proxy.to(recovered, 5432)
    await vi.waitFor(() => expect(received).toEqual(['early', 'gap']), 5000)
    const back = await sender.publish(route, 'back')
    expect(back.seq).toBeGreaterThan(missing.seq + 1)
    await vi.waitFor(() => expect(received).toEqual(['early', 'gap', 'back']))
    await sub.unsubscribe()
  } finally {
    proxy.close()
    config.broadcast = {}
  }
})

// Authority clocks, sequence numbers and version tokens differ. Compare what each token authorizes.
async function exercise(driver: RoomDriver, roomId: string, inc: string) {
  const answers: unknown[] = []
  const heard = new Map<string, number[]>()
  const head = { rev: 'start', currentInc: inc, state: 'open' as const, config: payload }
  await driver.directoryPut(roomId, inc, 0, 0)
  answers.push(await driver.compareExchangeHead(roomId, { form: 'absent' }, { head }))
  answers.push(await driver.compareExchangeHead(roomId, { form: 'absent' }, { head }))
  const attempts = lanes.map((lane) => {
    const messages: number[] = []
    heard.set(lane.kind, messages)
    return driver.subscribe(
      { roomId, inc, lane },
      {
        deliver(data) {
          if (typeof data !== 'string') messages.push(...data)
        },
      },
      lane.kind,
    )
  })
  await Promise.all(attempts.map(ready))
  const initial = await driver.directoryGet(roomId)
  if (!initial) throw new Error('missing directory entry')
  await driver.directoryPut(roomId, inc, 0, 0)
  await driver.directoryDelete(roomId, initial.version)
  answers.push((await driver.directoryList(roomId)).entries.map((e) => e.roomId))
  answers.push((await driver.directoryDue()).some((e) => e.roomId === roomId))
  let seed = 1269
  function random(n: number) {
    seed = (seed * 16807) % 2147483647
    return seed % n
  }
  for (let i = 0; i < 160; i++) {
    const lane = lanes[random(lanes.length)]
    if (!lane) throw new Error('No lane')
    const data = Uint8Array.of(i)
    const read = await driver.readCells(roomId, inc, { prefix: '', beside })
    if (read.kind !== 'read') throw new Error('Missing incarnation')
    const cells = new Map(read.cells)
    cells.delete('count')
    answers.push(cells, read.beside, read.lapsed)
    const choice = random(9)
    if (choice <= 1) {
      let version: string | null = read.versions.get(key) ?? null
      if (random(3) === 0) version = 'stale'
      const result = await driver.compareExchangeCells(roomId, inc, {
        expect: [{ key, version }],
        mutations: [
          { key, bytes: data },
          { key: 'ref:me', bytes: payload },
          { key: 'lease:one', bytes: data, lapsesInMs: -1 },
        ],
        counts: [{ key: 'count', delta: random(3), create: true }],
      })
      answers.push(result.kind)
      if (result.kind === 'committed') answers.push(result.counters.get('count')?.value)
    } else if (choice === 2) {
      const result = await driver.runOperation(
        roomId,
        inc,
        {
          name: 'removeView',
          plan(tx) {
            const present = tx.cell(key) !== undefined
            tx.dropPrefix('lease:')
            tx.dropMemberLanes(member)
            tx.writeExpiring({ key, bytes: data, ttlMs: 30000 })
            tx.commit(data)
            return present
          },
        },
        { key, hold: null },
      )
      if (result.kind !== 'done') throw new Error('Operation refused')
      await result.commit?.delivery
      answers.push(result.value, await driver.readExpiringCells(roomId, inc, [key]))
    } else if (choice === 3) {
      const check = await driver.checkIn(roomId, inc, {
        keep: { key: 'lease:one', bytes: data, lapsesInMs: 10000 },
        keys: [key],
        lapsing: 'lease:',
      })
      if (check.kind !== 'checked-in') throw new Error('Check-in refused')
      const control = await driver.readLaneOrder(roomId, inc, { kind: 'control' })
      answers.push(check.kept, check.head, check.cells, check.lapsed, check.controlSeq === (control?.seq ?? 0))
    } else if (choice === 4) {
      await driver.dropIncarnation(roomId, inc, (step) => step())
      answers.push(await driver.readHead(roomId))
    } else {
      const required = choice === 5 && { keys: [key], beside }
      const result = await driver.commitLane({ roomId, inc, lane }, data, {
        owner: member,
        retain: choice === 6 && (lane.kind === 'semantic' || lane.kind === 'binary'),
        required: required || undefined,
      })
      answers.push(result.kind)
      if (result.kind === 'accepted') await result.delivery
      if (result.kind === 'stale-cell') answers.push(result.key)
    }
    answers.push((await driver.readRetained(roomId, inc, lane))?.payload)
    answers.push((await driver.listRetained(roomId, inc, { track })).length)
    answers.push((await driver.readLaneOrder(roomId, inc, lane)) !== null)
  }
  const closing = { ...head, state: 'closing' as const, rev: 'end', closeLease: { id: 'lease', durationMs: 30000 } }
  answers.push((await driver.compareExchangeHead(roomId, { form: 'rev', rev: 'start' }, { head: closing })).kind)
  const target = { roomId, inc, lane: { kind: 'control' } } as const
  answers.push((await driver.commitLane(target, payload)).kind)
  const last = await driver.commitLane(target, payload, { closingLease: 'lease' })
  if (last.kind === 'accepted') await last.delivery
  answers.push(last.kind)
  answers.push(
    await driver.compareExchangeHead(
      roomId,
      { form: 'finalize', rev: 'end', lease: 'lease' },
      { head: { ...head, state: 'closed', currentInc: null, rev: 'closed' } },
    ),
  )
  await driver.dropIncarnation(roomId, inc, (step) => step())
  answers.push(await driver.readCells(roomId, inc, { keys: [key] }))
  await vi.waitFor(() => expect(attempts.every((a) => a.state() === 'closed')).toBe(true))
  return { answers, heard }
}
