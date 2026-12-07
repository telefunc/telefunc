import { expect, it } from 'vitest'
import type { HeadNext } from './contract.js'
import { MemoryRoomDriver } from './MemoryRoomDriver.js'

const head = (rev: string, currentInc: string | null): HeadNext => ({
  head: { rev, currentInc, state: currentInc === null ? 'closed' : 'open', config: new Uint8Array() },
})

it("relays presence to the incarnation's subscribers in order, stores nothing, and ends with the incarnation", async () => {
  const driver = new MemoryRoomDriver()
  await driver.compareExchangeHead('room', { form: 'absent' }, head('open', 'inc'))
  const relayed: string[] = []
  const attempt = driver.subscribe(
    { roomId: 'room', inc: 'inc', lane: { kind: 'presence' } },
    { deliver: (payload, info) => void relayed.push(`${new TextDecoder().decode(payload as Uint8Array)}@${info.seq}`) },
  )
  for (const relay of ['a', 'b']) driver.relay('room', 'inc', new TextEncoder().encode(relay))
  await new Promise((resolve) => setTimeout(resolve))
  const stored = {
    control: await driver.readLaneOrder('room', 'inc', { kind: 'control' }),
    retained: await driver.listRetained('room', 'inc'),
  }
  await driver.compareExchangeHead('room', { form: 'rev', rev: 'open' }, head('closed', null))
  driver.relay('room', 'inc', new TextEncoder().encode('after'))
  await new Promise((resolve) => setTimeout(resolve))
  expect({ relayed, stored, state: attempt.state() }).toEqual({
    relayed: ['a@1', 'b@2'],
    stored: { control: null, retained: [] },
    state: 'closed',
  })
})
