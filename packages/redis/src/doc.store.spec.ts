// A doc of `@telefunc/yjs` between servers, on Redis and Valkey: one server at a time saves it, and none once it is
// closed.
import { setTimeout as sleep } from 'node:timers/promises'
import type { Redis } from 'ioredis'
import { afterAll, describe, expect, it, vi } from 'vitest'
import * as Y from 'yjs'
import { close } from 'telefunc/client'
import { Room } from '@telefunc/room'
import { Doc } from '@telefunc/yjs'
import '@telefunc/yjs/client'
import '@telefunc/yjs/server'
import { atPage } from '../test/page.js'
import { atAnotherServer } from '../test/servers.js'
import { endReached, reached, runs, STORES } from '../test/stores.js'

afterAll(() => endReached())

/** The app of the other server: it keeps the doc where `openHere()` does. */
const OTHER_SERVER = `
const { Doc } = await import('@telefunc/yjs')
const { setTimeout: sleep } = await import('node:timers/promises')
const app = new Redis({ host: process.argv[1] })
const room = await Room.getOrCreate(id)
let saves = 0
const open = () =>
  Doc.open({
    room,
    name: 'text',
    load: () => app.getBuffer('app:' + id),
    save: (bytes) => (saves++, app.set('app:' + id, Buffer.from(bytes))),
  })`

const OTHER_APP = `${OTHER_SERVER}
const doc = await open()
const text = doc.getText()
const holds = async (word) => {
  while (!text.toString().includes(word)) await sleep(10)
}`

/** The doc on this server, and how often this server tried to save it, each time once `whileSaving` ran. */
async function openHere(admin: Redis, id: string, whileSaving = async () => {}) {
  const saved = { times: 0 }
  const room = await Room.getOrCreate(id)
  const doc = await Doc.open({
    room,
    name: 'text',
    load: () => admin.getBuffer(`app:${id}`),
    async save(bytes) {
      saved.times++
      await whileSaving()
      await admin.set(`app:${id}`, Buffer.from(bytes))
    },
  })
  return { doc, saved, text: doc.getText() }
}

async function storedText(admin: Redis, id: string): Promise<string | null> {
  const bytes = await admin.getBuffer(`app:${id}`)
  if (!bytes) return null
  const doc = new Y.Doc()
  Y.applyUpdate(doc, bytes)
  return doc.getText().toString()
}

const CLOSES = [
  ['Doc.close()', (id: string) => Doc.close({ room: id, name: 'text' })],
  ['Room.close()', (id: string) => Room.close(id)],
] as const

describe.runIf(runs)('a doc that two servers have open', () => {
  for (const [i, store] of STORES.entries()) {
    it(`${store.name}: is saved by one of them, with the edits of both`, async () => {
      const admin = await reached(store)
      const id = `doc-saved-${i}`
      const { saved, text } = await openHere(admin, id)
      const elsewhere = atAnotherServer(
        String(admin.options.host),
        id,
        `${OTHER_APP}
text.insert(0, 'eggs ')
await holds('milk')
await sleep(2_500)
console.log(saves)`,
      )
      await vi.waitFor(() => expect(text.toString()).toBe('eggs '), 10_000)
      text.insert(0, 'milk ')
      const [savesElsewhere] = await elsewhere
      const stored = await storedText(admin, id)
      admin.disconnect()

      expect({ stored, saves: saved.times, savesElsewhere }).toEqual({
        stored: 'milk eggs ',
        saves: 1,
        savesElsewhere: '0',
      })
    }, 60_000)

    it(`${store.name}: is saved by the other once the one that saved it is gone`, async () => {
      const admin = await reached(store)
      const id = `doc-taken-over-${i}`
      const elsewhere = atAnotherServer(
        String(admin.options.host),
        id,
        `${OTHER_APP}
await app.set('opened:' + id, '')
await holds('milk')`,
      )
      await vi.waitFor(async () => expect(await admin.exists(`opened:${id}`)).toBe(1), 10_000)
      const { saved, text } = await openHere(admin, id)
      text.insert(0, 'milk')
      await elsewhere
      const savesBefore = saved.times
      await admin.del(await admin.keys('tf:0:{servers}:*'))
      await vi.waitFor(async () => {
        expect(await storedText(admin, id)).toBe('milk')
      }, 10_000)
      admin.disconnect()

      expect({ savesBefore, saves: saved.times }).toEqual({ savesBefore: 0, saves: 1 })
    }, 60_000)

    it.each(CLOSES)(
      `${store.name}: %s saves the last edit and nothing after that, so the app can delete it`,
      async (how, closeDoc) => {
        const admin = await reached(store)
        const id = `doc-closed-${i}-${how}`
        const elsewhere = atAnotherServer(
          String(admin.options.host),
          id,
          `${OTHER_APP}
const destroyed = new Promise((resolve) => doc.on('destroy', resolve))
text.insert(0, 'eggs ')
await destroyed
await sleep(2_500)
console.log(saves)`,
        )
        await vi.waitFor(async () => expect(await storedText(admin, id)).toBe('eggs '), 10_000)
        const { saved, text } = await openHere(admin, id)
        text.insert(0, 'milk ')
        await closeDoc(id)
        const closed = await storedText(admin, id)
        await admin.del(`app:${id}`)
        const [savesElsewhere] = await elsewhere
        const stored = await storedText(admin, id)
        admin.disconnect()

        expect(closed).toBe('milk eggs ')
        expect({ stored, saves: saved.times, savesElsewhere }).toEqual({ stored: null, saves: 0, savesElsewhere: '2' })
      },
      60_000,
    )

    it.each(CLOSES)(
      `${store.name}: %s saves what was just typed in a doc kept after the last page left`,
      async (how, closeDoc) => {
        const admin = await reached(store)
        const id = `doc-kept-${i}-${how}`
        const { doc, text } = await openHere(admin, id)
        const page = await atPage(doc)
        text.insert(0, 'milk')
        await close(page)
        await vi.waitFor(async () => expect(await storedText(admin, id)).toBe('milk'), 10_000)
        text.insert(0, 'more ')
        await closeDoc(id)
        const closed = await storedText(admin, id)
        admin.disconnect()

        expect(closed).toBe('more milk')
      },
      60_000,
    )

    it.each(CLOSES)(
      `${store.name}: %s throws and leaves everything open where another server can't save the last edit`,
      async (how, closeDoc) => {
        const admin = await reached(store)
        const id = `doc-unsaved-${i}-${how}`
        const elsewhere = atAnotherServer(
          String(admin.options.host),
          id,
          `${OTHER_SERVER}
const save = app.set.bind(app)
app.set = async (...args) => {
  if (await app.exists('locked:' + id)) throw new Error('The database is locked')
  return await save(...args)
}
const doc = await open()
const closed = new Promise((resolve) => doc.onClose(resolve))
await save('opened:' + id, '')
await closed
await sleep(1_000)`,
        )
        await vi.waitFor(async () => expect(await admin.exists(`opened:${id}`)).toBe(1), 10_000)
        const { doc, text } = await openHere(admin, id)
        const idle = await Doc.open({ room: await Room.getOrCreate(id), name: 'idle' })
        await admin.set(`locked:${id}`, '')
        text.insert(0, 'milk')
        await expect(closeDoc(id)).rejects.toThrow('The database is locked')
        const areOpen = !doc.isClosed && !idle.isClosed
        await admin.del(`locked:${id}`)
        await closeDoc(id)
        await elsewhere
        const stored = await storedText(admin, id)
        admin.disconnect()

        expect({ areOpen, isClosed: doc.isClosed, stored }).toEqual({ areOpen: true, isClosed: true, stored: 'milk' })
      },
      60_000,
    )

    it(`${store.name}: Room.close() closes a room while a doc in which nobody typed can't be loaded`, async () => {
      const admin = await reached(store)
      const id = `doc-unread-${i}`
      const opening = Doc.open({
        room: await Room.getOrCreate(id),
        name: 'text',
        async load() {
          await sleep(1_000)
          throw new Error('The database is locked')
        },
        save() {},
      })
      const opened = expect(opening).rejects.toThrow()
      await Room.close(id)
      const room = await Room.get(id)
      await opened
      admin.disconnect()

      expect(room).toBe(null)
    }, 60_000)

    it(`${store.name}: Room.close() saves a doc that is opened while another one is still being saved`, async () => {
      const admin = await reached(store)
      const id = `doc-late-${i}`
      const { promise: saveEnds, resolve: endSave } = Promise.withResolvers<void>()
      const { saved, text } = await openHere(admin, id, () => saveEnds)
      text.insert(0, 'milk')
      await vi.waitFor(() => expect(saved.times).toBe(1), 10_000)
      const closing = Room.close(id)
      let isLateSaved = false
      const late = await Doc.open({
        room: await Room.getOrCreate(id),
        name: 'late',
        load: () => null,
        async save() {
          await sleep(200)
          isLateSaved = true
        },
      })
      late.getText().insert(0, 'eggs')
      endSave()
      await closing
      admin.disconnect()

      expect(isLateSaved).toBe(true)
    }, 60_000)

    it(`${store.name}: an edit in a doc kept after the last page left stays out of its replacement`, async () => {
      const admin = await reached(store)
      const id = `doc-replaced-${i}`
      const { doc, text } = await openHere(admin, id)
      const page = await atPage(doc)
      text.insert(0, 'milk')
      await close(page)
      await vi.waitFor(async () => expect(await storedText(admin, id)).toBe('milk'), 10_000)
      await Doc.close({ room: id, name: 'text' })
      await admin.del(`app:${id}`)

      const again = await openHere(admin, id)
      again.text.insert(0, 'eggs')
      text.insert(0, 'more ')
      await vi.waitFor(async () => expect(await storedText(admin, id)).toBe('eggs'), 10_000)
      admin.disconnect()

      expect(doc.isClosed).toBe(true)
    }, 60_000)

    it(`${store.name}: can't be opened while a close waits for a save, and is saved once it is opened again`, async () => {
      const admin = await reached(store)
      const id = `doc-refused-${i}`
      const elsewhere = atAnotherServer(
        String(admin.options.host),
        id,
        `${OTHER_SERVER}
const told = async (what) => {
  while (!(await app.exists(what + id))) await sleep(10)
}
await told('closing:')
await open().then(() => console.log('opened'), () => console.log('refused'))
await app.set('answered:' + id, '')
await told('saved:')`,
      )
      const { promise: saveEnds, resolve: endSave } = Promise.withResolvers<void>()
      const { doc, saved, text } = await openHere(admin, id, async () => {
        if (saved.times === 2) await saveEnds
        else if (saved.times === 1) text.insert(0, 'more ')
      })
      text.insert(0, 'milk ')
      const destroyed = new Promise((resolve) => doc.on('destroy', resolve))
      let isClosed = false
      const closing = Doc.close({ room: id, name: 'text' }).then(() => (isClosed = true))
      await destroyed
      await expect(openHere(admin, id)).rejects.toThrow()
      await admin.set(`closing:${id}`, '')
      await vi.waitFor(async () => expect(await admin.exists(`answered:${id}`)).toBe(1), 10_000)
      const wasClosed = isClosed
      endSave()
      await closing
      const again = await openHere(admin, id)
      again.text.insert(0, 'eggs ')
      await vi.waitFor(async () => expect(await storedText(admin, id)).toBe('eggs more milk '), 10_000)
      await admin.set(`saved:${id}`, '')
      const answers = await elsewhere
      admin.disconnect()

      expect({ wasClosed, answers }).toEqual({ wasClosed: false, answers: ['refused'] })
    }, 60_000)
  }
})
