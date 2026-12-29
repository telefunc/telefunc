// A doc of `@telefunc/yjs` on a server that can't reach the store, on Redis and Valkey: another server goes on with it
// where the last page leaves meanwhile, and the doc closes where the server missed edits for good.
import type { Redis } from 'ioredis'
import { afterAll, afterEach, describe, expect, it, vi } from 'vitest'
import { config } from 'telefunc'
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
afterEach(() => {
  vi.restoreAllMocks()
  config.broadcast = {}
})

/** When a server saves and leaves a doc that no page there has open, whoever hosts it (`ServerDoc.ts`). */
const UNUSED_MS = 10_000

/** How long an outage may last, in a row that outlasts it. */
const RECONNECT_TIMEOUT_MS = 1_000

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

/** Doc `name` of room `id`, on this server. */
async function openHere(admin: Redis, id: string, name: string) {
  const room = await Room.getOrCreate(id)
  return await Doc.open({
    room,
    name,
    load: () => admin.getBuffer(`app:${name}`),
    save: (bytes) => admin.set(`app:${name}`, Buffer.from(bytes)),
  })
}

/** The same, as a page of this server has it open and may edit it. */
async function openAtPage(admin: Redis, id: string, name: string) {
  const doc = await openHere(admin, id, name)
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

describe.runIf(runs)('a server that is away for longer than edits are kept', () => {
  for (const [i, store] of STORES.entries()) {
    it(`${store.name}: closes the doc with a NetworkError, and opens it again with what it missed`, async () => {
      config.broadcast = { reconnectTimeout: RECONNECT_TIMEOUT_MS }
      const at = await rows.reached(store)
      const id = `doc-gone-${i}`
      const page = await openAtPage(at.admin, id, 'text')
      const onServer = await openHere(at.admin, id, 'text')
      const closes = new Map<string, string | undefined>()
      page.onClose((err) => closes.set('page', err?.name))
      onServer.onClose((err) => closes.set('server', err?.name))
      const elsewhere = atAnotherServer(
        at.host,
        id,
        `const { config } = await import('telefunc')
config.broadcast = { reconnectTimeout: ${RECONNECT_TIMEOUT_MS} }${OTHER_APP.replace(
          "while (!(await app.exists('back:' + id))) await sleep(10)",
          `while (!(await app.exists('back:' + id))) {
  doc.getText().insert(0, 'milk ')
  await sleep(100)
}`,
        )}
while (!(await app.exists('done:' + id))) await sleep(10)`,
      )
      await whileCutOff(at, id, () => new Promise((resolve) => setTimeout(resolve, 5 * RECONNECT_TIMEOUT_MS)))
      await vi.waitFor(() => expect(closes.size).toBe(2), 10_000)
      const told = Object.fromEntries(closes)
      const again = await openAtPage(at.admin, id, 'text')
      const text = again.getText().toString()
      await close(again)
      await at.admin.set(`done:${id}`, '')
      await elsewhere
      at.admin.disconnect()

      expect(told).toEqual({ page: 'NetworkError', server: 'NetworkError' })
      expect([again === page, text.includes('milk milk')]).toEqual([true, true])
    }, 60_000)
  }
})
