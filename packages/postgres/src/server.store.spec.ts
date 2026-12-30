import { expect, it, vi } from 'vitest'
import { Room } from '@telefunc/room'
import { Doc } from '@telefunc/yjs'
import { atAnotherServer, databases, rows } from '../test/documents.js'

for (const store of databases) {
  it(`${store.name} carries a private request and reply, and takes over the host of a killed server`, async () => {
    const { host, admin } = await rows(store)
    const id = crypto.randomUUID()
    const room = await Room.create(id)
    const child = atAnotherServer(
      host,
      id,
      `
const { promise, resolve } = Promise.withResolvers()
await Room.host(await Room.get(id), async (room, host) => {
  await host.setMeta({score: 7})
  host.listen(word => word + '!')
  await app.set('ready', '')
  resolve()
})
await promise
while (!(await app.exists('stop'))) await new Promise(resolve => setTimeout(resolve, 20))
process.kill(process.pid, 'SIGKILL')`,
    )
    await vi.waitFor(async () => expect(await admin.exists('ready')).toBe(1), 10000)
    const ran: unknown[] = []
    const remote = await Room.host(room, (_, host) => void ran.push(host.meta))
    const me = await room.join()
    expect(await me.send(remote, 'hi', { ack: true })).toBe('hi!')
    expect(ran).toHaveLength(0)
    await admin.set('stop', '')
    await expect(child).rejects.toMatchObject({ signal: 'SIGKILL' })
    await vi.waitFor(() => expect(ran).toEqual([{ score: 7 }]), 25000)
    await Room.close(id)
  }, 60000)

  it(`${store.name} sends a 1 MiB edit to the other server`, async () => {
    const { host, admin } = await rows(store)
    const id = crypto.randomUUID()
    const room = await Room.create(id)
    const doc = await Doc.open({ room, name: 'text' })
    const child = atAnotherServer(
      host,
      id,
      `
const { Doc } = await import('@telefunc/yjs')
const doc = await Doc.open({ room: await Room.get(id), name: 'text' })
await app.set('ready', '')
while (doc.getText().length < 1048576) await new Promise(resolve => setTimeout(resolve, 20))
console.log(doc.getText().toString() === 'a'.repeat(1048576))`,
    )
    await vi.waitFor(async () => expect(await admin.exists('ready')).toBe(1), 10000)
    doc.getText().insert(0, 'a'.repeat(1048576))
    expect(await child).toEqual(['true'])
    await Room.close(id)
  }, 60000)
}
