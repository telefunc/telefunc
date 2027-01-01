import { setTimeout as sleep } from 'node:timers/promises'
import { expect, it } from 'vitest'
import { Room } from '@telefunc/room'
import { docOutageCases } from '../../redis/test/docOutageCases.js'
import { atAnotherServer, rows, databases } from '../test/documents.js'

docOutageCases(databases, rows, atAnotherServer)

for (const store of databases) {
  it(`${store.name} answers a room lookup made while disconnected`, async () => {
    const { host, to } = await rows(store)
    const id = crypto.randomUUID()
    await Room.create(id)
    to('')
    await sleep(100)
    const lookup = Room.get(id)
    setTimeout(() => to(host), 200)
    expect((await lookup)?.id).toBe(id)
    await Room.close(id)
  })
}
