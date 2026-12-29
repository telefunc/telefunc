// A doc of `@telefunc/yjs` whose last page on the server that saves it leaves while that server can't reach the store,
// on Redis and Valkey: another server that has the doc open goes on with it.
import type { Redis } from 'ioredis'
import { afterAll, afterEach, describe, expect, it, vi } from 'vitest'
import { close } from 'telefunc/client'
import { Room } from '@telefunc/room'
import { Doc } from '@telefunc/yjs'
import '@telefunc/yjs/client'
import '@telefunc/yjs/server'
import { standaloneRows, type StandaloneRow } from '../test/endpoints.js'
import { atPage } from '../test/page.js'
import { atAnotherServer } from '../test/servers.js'
import { runs, STORES } from '../test/stores.js'

const rows = standaloneRows()
afterAll(() => rows.end())
afterEach(() => void vi.restoreAllMocks())

/** When a server saves and leaves a doc that no page there has open, whoever hosts it (`ServerDoc.ts`). */
const UNUSED_MS = 10_000

/** The other server has the doc open, says so, and waits until this one is back. */
const OTHER_APP = `
const { Doc } = await import('@telefunc/yjs')
const { setTimeout: sleep } = await import('node:timers/promises')
const app = new Redis({ host: process.argv[1] })
const room = await Room.getOrCreate(id)
const doc = await Doc.open({
  room,
  name: 'text',
  load: () => app.getBuffer('app:text'),
  save: (bytes) => app.set('app:text', Buffer.from(bytes)),
})
const openedAt = Date.now()
await app.set('opened:' + id, '')
while (!(await app.exists('back:' + id))) await sleep(10)`

/** Doc `name` of room `id`, as a page of this server has it open and may edit it. */
async function openAtPage(admin: Redis, id: string, name: string) {
  const room = await Room.getOrCreate(id)
  const doc = await Doc.open({
    room,
    name,
    load: () => admin.getBuffer(`app:${name}`),
    save: (bytes) => admin.set(`app:${name}`, Buffer.from(bytes)),
  })
  Doc.allow(doc, { edit: true })
  return await atPage(doc)
}

/** Does `work` while this server can't reach the store, once the other server has the doc open. */
async function whileCutOff(at: StandaloneRow, id: string, work: (reports: string[]) => Promise<void>): Promise<void> {
  await vi.waitFor(async () => expect(await at.admin.exists(`opened:${id}`)).toBe(1), 10_000)
  const reports: string[] = []
  vi.spyOn(console, 'error').mockImplementation((error) => void reports.push(String(error)))
  at.to('')
  await work(reports)
  at.to(at.host)
  await at.admin.set(`back:${id}`, '')
}

describe.runIf(runs)('a server that is cut off as its last page leaves a doc', () => {
  for (const [i, store] of STORES.entries()) {
    it(`${store.name}: lets another one save it once it is back, though it saves another doc`, async () => {
      const at = await rows.reached(store)
      const id = `doc-let-go-${i}`
      const page = await openAtPage(at.admin, id, 'text')
      const other = await openAtPage(at.admin, id, 'other')
      const elsewhere = atAnotherServer(
        at.host,
        id,
        `${OTHER_APP}
doc.getText().insert(0, 'milk')
while (!(await app.exists('app:text'))) await sleep(10)
console.log(Date.now() - openedAt < ${UNUSED_MS})`,
      )
      await whileCutOff(at, id, async (reports) => {
        await close(page)
        await vi.waitFor(() => expect(reports.join()).toContain("can't reach"), 10_000)
      })
      const answers = await elsewhere
      await close(other)
      at.admin.disconnect()

      expect(answers).toEqual(['true'])
    }, 60_000)

    it(`${store.name}: tells the others its last edit once it is back, though it saved it`, async () => {
      const at = await rows.reached(store)
      const id = `doc-last-edit-${i}`
      const page = await openAtPage(at.admin, id, 'text')
      const elsewhere = atAnotherServer(
        at.host,
        id,
        `${OTHER_APP}
while (doc.getText().toString() !== 'milk') await sleep(10)
console.log(Date.now() - openedAt < ${UNUSED_MS})`,
      )
      await whileCutOff(at, id, async () => {
        page.getText().insert(0, 'milk')
        await close(page)
        await vi.waitFor(async () => expect(await at.admin.exists('app:text')).toBe(1), 10_000)
      })
      const answers = await elsewhere
      at.admin.disconnect()

      expect(answers).toEqual(['true'])
    }, 60_000)
  }
})
