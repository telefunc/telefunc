import * as decoding from 'lib0/decoding'
import * as encoding from 'lib0/encoding'
import { Broadcast } from 'telefunc'
import { afterEach, beforeEach, expect, test, vi } from 'vitest'
import * as Y from 'yjs'
import { AppStore, type DocStore } from './AppStore.js'
import { Doc } from './Doc.js'
import { DocStorage } from './DocStorage.js'
import { updateMessage } from './syncMessages.js'

beforeEach(() => void vi.useFakeTimers())
afterEach(() => void vi.useRealTimers())

test('an edit is saved two seconds later, and the last one as the last page leaves', async () => {
  const app = appStore()
  const server = await openOnServer('note', app)
  server.write('Milk')
  await vi.advanceTimersByTimeAsync(1_900)
  expect(app.saved).toEqual([])
  await vi.advanceTimersByTimeAsync(200)
  expect(app.saved).toEqual(['Milk'])

  server.write(', eggs')
  server.storage.saveNow()
  await vi.advanceTimersByTimeAsync(10)
  expect(app.saved).toEqual(['Milk', 'Milk, eggs'])
  await server.storage.leave()
})

test('a save that throws runs again', async () => {
  const app = appStore()
  const server = await openOnServer('failing', app)
  app.beforeSave = async () => {
    app.beforeSave = async () => {}
    throw new Error('The database is away')
  }
  server.write('Milk')
  await vi.advanceTimersByTimeAsync(2_100)
  expect(app.saved).toEqual([])
  await vi.advanceTimersByTimeAsync(4_000)
  expect(app.saved).toEqual(['Milk'])
  await server.storage.leave()
})

test('Doc.close() waits for the save under way and refuses openings, and nothing is saved after it', async () => {
  const app = appStore()
  const server = await openOnServer('closed', app)
  app.beforeSave = () => sleep(3_000)
  server.write('Milk')
  await vi.advanceTimersByTimeAsync(2_500)
  server.write(', eggs')
  let isClosed = false
  void Doc.close('closed').then(() => (isClosed = true))
  await vi.advanceTimersByTimeAsync(100)
  const opening = openStorage(new Y.Doc({ guid: 'closed' }), app)
  await vi.advanceTimersByTimeAsync(1_900)
  expect([isClosed, app.saved]).toEqual([false, []])
  await vi.advanceTimersByTimeAsync(1_000)
  expect([isClosed, app.saved]).toEqual([true, ['Milk']])
  expect(await opening).toBe(null)
  await vi.advanceTimersByTimeAsync(60_000)
  expect(app.saved).toEqual(['Milk'])
})

test('a doc opened on another server while the last save runs holds the last edit', async () => {
  const app = appStore()
  const server = await openOnServer('handed over', app)
  app.beforeSave = () => sleep(1_000)
  server.write('Milk')
  server.storage.saveNow()
  await vi.advanceTimersByTimeAsync(500)
  expect(app.saved).toEqual([])
  const other = await openOnServer('handed over', app)
  expect(other.doc.getText().toString()).toBe('Milk')
})

test('opening a doc on another server saves nothing', async () => {
  const app = appStore()
  const server = await openOnServer('viewed', app)
  server.write('Milk, eggs')
  server.doc.getText().delete(4, 6)
  await vi.advanceTimersByTimeAsync(2_100)
  expect(app.saved).toEqual(['Milk'])
  const viewing = new Y.Doc({ guid: 'viewed' })
  Y.applyUpdate(viewing, Y.encodeStateAsUpdate(server.doc))
  await openStorage(viewing, app)
  await vi.advanceTimersByTimeAsync(10_000)
  expect(app.saved).toEqual(['Milk'])
})

test('a save that hangs is given up after a minute', async () => {
  const app = appStore()
  const server = await openOnServer('hanging', app)
  const other = await openOnServer('hanging', app)
  app.beforeSave = () => {
    app.beforeSave = async () => {}
    return new Promise(() => {})
  }
  server.write('Milk')
  await vi.advanceTimersByTimeAsync(3_000)
  other.write('Eggs')
  await vi.advanceTimersByTimeAsync(55_000)
  expect(app.saved).toEqual([])
  await vi.advanceTimersByTimeAsync(10_000)
  expect(app.saved.at(-1)).toContain('Milk')
  expect(app.saved.at(-1)).toContain('Eggs')
  let isClosed = false
  void Doc.close('hanging').then(() => (isClosed = true))
  await vi.advanceTimersByTimeAsync(1_000)
  expect(isClosed).toBe(true)
})

test('an edit that a server missed and then asked for is saved, as its last save may lack it', async () => {
  const app = appStore()
  let asking = 0
  Broadcast.subscribeBinary('yjs:missed', (message) => {
    asking = decoding.readVarUint(decoding.createDecoder(message))
  })
  await Doc.open('missed', app)
  await publishEdit('missed', { to: asking })
  await vi.advanceTimersByTimeAsync(3_000)
  expect(app.saved).toEqual(['Milk'])
})

test('an edit is saved that came from a server that does not store the doc', async () => {
  const app = appStore()
  await Doc.open('elsewhere', app)
  await publishEdit('elsewhere', { to: 1 })
  await vi.advanceTimersByTimeAsync(3_000)
  expect(app.saved).toEqual(['Milk'])
})

/** As another server sends it. */
async function publishEdit(id: string, { to }: { to: number }): Promise<void> {
  const onOtherServer = new Y.Doc()
  onOtherServer.getText().insert(0, 'Milk')
  const message = encoding.encode((encoder) => {
    encoding.writeVarUint(encoder, 2)
    encoding.writeVarUint(encoder, to)
    encoding.writeUint8Array(encoder, updateMessage(Y.encodeStateAsUpdate(onOtherServer)))
  })
  await Broadcast.publishBinary(`yjs:${id}`, message)
}

type App = DocStore & { saved: string[]; beforeSave: () => Promise<void> }

function appStore(): App {
  let stored: Uint8Array | null = null
  const app: App = {
    saved: [],
    beforeSave: async () => {},
    load: () => stored,
    async save(bytes) {
      await app.beforeSave()
      stored = bytes
      app.saved.push(textOf(bytes))
    },
  }
  return app
}

function openStorage(doc: Y.Doc, app: App): Promise<DocStorage | null> {
  return DocStorage.open(doc, new AppStore(app), { onClosed: () => {}, onSaved: () => {} })
}

async function openOnServer(id: string, app: App) {
  const doc = new Y.Doc({ guid: id })
  const storage = await openStorage(doc, app)
  if (!storage) throw new Error('Expected a doc that is stored')
  doc.on('update', (update, origin) => {
    if (origin !== DocStorage) storage.keep(update)
  })
  const text = doc.getText()
  return { doc, storage, write: (words: string) => text.insert(text.length, words) }
}

function textOf(bytes: Uint8Array): string {
  const doc = new Y.Doc()
  Y.applyUpdate(doc, bytes)
  return doc.getText().toString()
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms))
}
