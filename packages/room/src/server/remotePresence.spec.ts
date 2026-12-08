import { expect, it, onTestFinished, vi } from 'vitest'
import { hostLocal, type DriverAttempt } from 'telefunc/__internal'
import { MemoryRoomDriver } from '../backend/MemoryRoomDriver.js'
import { Room } from '../index.js'

const wait = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms))

/** The next `Room.get()` builds a replica of its own, with an instance of its own, as another process would. */
const inAnotherProcess = () => hostLocal(Symbol.for('telefunc.room.replicas'), () => new Map()).clear()

const shown = (room: Room) =>
  room.presence().map(({ participant, state }) => [(participant.meta as { name: string }).name, state])

it("drops a member's presence it cleared while another process's presence lane was stopped", async () => {
  const roomA = await Room.create(`remote-presence-stop-${crypto.randomUUID()}`)
  onTestFinished(() => Room.close(roomA.id))
  const bob = await roomA.join({ meta: { name: 'Bob' } })
  inAnotherProcess()
  const roomB = await Room.get(roomA.id)
  roomB.onChange(() => {})
  const stopListening = roomB.onPresence(() => {})
  await wait(100)
  bob.setPresence({ typing: true })
  await wait(100)
  const whileListening = shown(roomB)
  stopListening()
  await wait(100)
  const stopped = shown(roomB)
  bob.setPresence(null)
  await wait(100)
  roomB.onPresence(() => {})
  await wait(200)
  expect({ whileListening, stopped, again: shown(roomB) }).toEqual({
    whileListening: [['Bob', { typing: true }]],
    stopped: [],
    again: [],
  })
})

it("drops a member's presence it cleared while another process's presence lane was lost", async () => {
  const attempts: DriverAttempt[] = []
  const { subscribe, relay } = MemoryRoomDriver.prototype
  vi.spyOn(MemoryRoomDriver.prototype, 'subscribe').mockImplementation(function (this: MemoryRoomDriver, ...args) {
    const attempt = subscribe.apply(this, args)
    if (args[0].lane.kind === 'presence') attempts.push(attempt)
    return attempt
  })
  let lost = false
  vi.spyOn(MemoryRoomDriver.prototype, 'relay').mockImplementation(function (this: MemoryRoomDriver, ...args) {
    if (!lost) relay.apply(this, args)
  })
  onTestFinished(() => {
    vi.restoreAllMocks()
  })
  // As a driver tells its connection dropped and came back.
  const transition = (state: 'lost' | 'ready') => {
    lost = state === 'lost'
    for (const attempt of attempts) (attempt as unknown as { transition(state: string): void }).transition(state)
  }
  const roomA = await Room.create(`remote-presence-lost-${crypto.randomUUID()}`)
  onTestFinished(() => Room.close(roomA.id))
  const bob = await roomA.join({ meta: { name: 'Bob' } })
  const tia = await roomA.join({ meta: { name: 'Tia' } })
  inAnotherProcess()
  const roomB = await Room.get(roomA.id)
  roomB.onPresence(() => {})
  await wait(100)
  bob.setPresence({ typing: true })
  tia.setPresence({ typing: true })
  await wait(100)
  const beforeLoss = shown(roomB)
  transition('lost')
  bob.setPresence(null)
  await wait(100)
  transition('ready')
  await wait(200)
  expect({ beforeLoss, recovered: shown(roomB) }).toEqual({
    beforeLoss: [
      ['Bob', { typing: true }],
      ['Tia', { typing: true }],
    ],
    recovered: [['Tia', { typing: true }]],
  })
})
