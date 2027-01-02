import { expect, test, vi } from 'vitest'
import * as Y from 'yjs'
import { ConnectedPage } from '../server/ConnectedPage.js'
import { ReceivedEdits } from '../server/ReceivedEdits.js'
import { Servers } from '../server/Servers.js'
import type { Edits } from '../shared/contracts.js'
import { editMessage } from '../shared/pageMessages.js'
import { PageDoc } from './PageDoc.js'
import { PageEdits } from './PageEdits.js'

const SEEDS = Array.from({ length: 10 }, (_, seed) => seed)
/** What the server does with the edits of each page. */
const PAGES: Edits[] = ['asked', 'asked', 'applied', 'refused']
const EDITS = 400
const MAX_CARDS = 3
const MAX_BYTES = 1000

test.each(SEEDS)('edits that fail leave no trace: %i', async (seed) => {
  const random = randomOf(seed)
  const server = new PageDoc('room', 'doc')
  const pages = PAGES.map((edits) => openPage(server, edits))
  // Of edits made at once, the ID decides which comes first
  for (const doc of [server, ...pages.map((page) => page.doc)]) doc.clientID = Math.floor(random() * 2 ** 32)
  server.on('update', (update: Uint8Array, origin: unknown) => {
    for (const { connection } of pages)
      if (connection.serverEnd !== origin) connection.serverEnd.sendEdit(editMessage(update))
  })
  // The app can answer an edit with one of its own
  const cards = server.getArray('cards')
  cards.observe(() => {
    if (cards.length > MAX_CARDS) cards.delete(0, 1)
  })

  let made = 0
  while (made < EDITS) {
    const page = pick(pages, random)
    const step = random()
    if (step < 0.38) {
      let value = `${made++} `
      if (random() < 0.1) value = value.repeat(MAX_BYTES)
      edit(page, value, random)
    } else if (step < 0.4) {
      cards.insert(0, [new Y.Text(`${made++} `)])
    } else if (step < 0.65) {
      await page.connection.toServer.deliver()
    } else if (step < 0.92) {
      await page.connection.toPage.deliver()
    } else if (step < 0.98) {
      page.may.edit = random() < 0.6
    } else if (page.connection.channel.isConnected) {
      await page.loseConnection()
    } else if (page.connection.channel.isClosed) {
      page.reconnect(pick(PAGES, random))
    } else {
      page.connection.channel.isClosed = true
    }
  }
  for (const page of pages) if (!page.connection.channel.isConnected) page.reconnect(pick(PAGES, random))
  do {
    for (const page of pages) await exchange(page)
  } while (pages.some(({ connection }) => connection.toServer.queue.length + connection.toPage.queue.length > 0))

  const accepted = contentOf(server)
  for (const { doc, editor } of pages) {
    expect(contentOf(doc)).toEqual(accepted)
    expect(charactersOf(editor)).toEqual(charactersOf(doc.getText('text')))
  }
  expect(server.store.pendingStructs).toBe(null)
})

test('undo passes over an edit that was taken back', async () => {
  const page = openPage(new PageDoc('room', 'doc'))
  const text = page.doc.getText('text')
  text.insert(0, 'milk')
  await exchange(page)

  page.may.edit = false
  text.delete(0, 4)
  await exchange(page)
  expect(text.toString()).toBe('milk')

  page.undoManager.undo()
  expect(text.toString()).toBe('')
})

test('a card that comes back is the one that the app got in its observer', async () => {
  const server = new PageDoc('room', 'doc')
  const page = openPage(server)
  const board = page.doc.getArray<Y.Map<unknown>>('board')
  let shown: Y.Map<unknown>[] = []
  board.observe(() => {
    shown = board.toArray()
    for (const card of shown) tagsOf(card).get(1)
  })
  board.push([new Y.Map<unknown>(Object.entries({ title: 'milk', tags: Y.Array.from(['a', 'b', 'c']) }))])
  await exchange(page)

  const [deleted] = shown
  page.may.edit = false
  board.delete(0)
  await exchange(page)
  page.may.edit = true
  const [card] = shown
  if (!card || !deleted) throw new Error('No card')
  deleted.set('title', 'eggs')
  let changes = 0
  card.observe(() => changes++)
  card.delete('title')
  tagsOf(card).delete(1)
  await exchange(page)
  expect(changes).toBe(1)
  expect(tagsOf(card).length).toBe(2)
  for (const doc of [page.doc, server]) expect(doc.getArray('board').toJSON()).toEqual([{ tags: ['a', 'c'] }])
})

test('what a page that may only read loads and edits leaves no trace in a copy', async () => {
  const page = openPage(new PageDoc('room', 'doc'), 'refused')
  page.doc.getText('text').insert(0, 'milk')
  await exchange(page)
  Y.applyUpdate(page.doc, savedCopy(1, 1))
  page.doc.getArray<Y.Text>('cards').get(0).insert(0, 'eggs')
  await exchange(page)

  const copy = new PageDoc('room', 'copy')
  Y.applyUpdate(copy, Y.encodeStateAsUpdate(page.doc))
  expect(contentOf(copy)).toEqual({ text: [], map: {}, cards: [] })
  expect(copy.store.pendingStructs).toBe(null)
})

test('an app that saves each update has the later edits in full', async () => {
  const page = openPage(new PageDoc('room', 'doc'))
  const saved = new Y.Doc()
  page.doc.on('update', (update: Uint8Array) => Y.applyUpdate(saved, update))
  const text = page.doc.getText('text')

  page.may.edit = false
  text.insert(0, 'refused')
  await exchange(page)
  page.may.edit = true
  text.insert(0, 'milk and eggs')
  await exchange(page)
  expect(saved.getText('text').toString()).toBe('milk and eggs')
})

test('a value that is too large leaves the one before it', async () => {
  const page = openPage(new PageDoc('room', 'doc'), 'applied')
  // It keeps what was deleted, which not every app does
  page.undoManager.destroy()
  const map = page.doc.getMap('map')
  map.set('title', 'Shopping')
  map.set('title', 'x'.repeat(MAX_BYTES))
  await exchange(page)
  expect(map.get('title')).toBe('Shopping')
})

test('a refused value leaves the one that another page set meanwhile', async () => {
  const server = new PageDoc('room', 'doc')
  const page = openPage(server)
  server.on('update', (update: Uint8Array) => page.connection.serverEnd.sendEdit(editMessage(update)))
  // Of two values set at once, the one of the higher ID wins
  server.clientID = 1
  page.doc.clientID = 2

  page.may.edit = false
  page.doc.getMap('map').set('title', 'refused')
  server.getMap('map').set('title', 'Shopping')
  await page.connection.toPage.deliver()
  await exchange(page)
  expect(page.doc.getMap('map').get('title')).toBe('Shopping')
})

test('what an app deletes in answer to a take-back comes back', async () => {
  const server = new PageDoc('room', 'doc')
  const page = openPage(server)
  server.on('update', (update: Uint8Array) => page.connection.serverEnd.sendEdit(editMessage(update)))
  const cards = page.doc.getArray<Y.Text>('cards')
  for (const card of ['a', 'b', 'c']) cards.push([new Y.Text(card)])
  await exchange(page)

  page.may.edit = false
  cards.delete(1)
  server.getArray('cards').push([new Y.Text('d')])
  await page.connection.toPage.deliver()
  await exchange(page)
  expect(cards.toJSON()).toEqual(['a', 'b', 'c', 'd'])
})

test('a page that goes on under the ID of an earlier one deletes nothing of it', async () => {
  const server = new PageDoc('room', 'doc')
  for (const word of ['one', 'two']) {
    const { doc, connection } = openPage(server, 'applied')
    Y.applyUpdate(doc, Y.encodeStateAsUpdate(server), connection.channel)
    doc.clientID = 1
    doc.getArray('words').push([word])
    await exchange({ connection })
  }
  expect(server.getArray('words').toArray()).toEqual(['one', 'two'])
})

test('what was written without a connection arrives, or is undone where it is refused', async () => {
  const server = new PageDoc('room', 'doc')
  const page = openPage(server, 'applied')
  // It keeps what was deleted, which not every app does
  page.undoManager.destroy()
  const text = page.doc.getText('text')
  text.insert(0, 'milk')
  await exchange(page)

  await page.loseConnection()
  text.insert(4, ' and eggs')
  server.getText('text').insert(0, 'buy ')
  page.reconnect('applied')
  await exchange(page)
  for (const doc of [page.doc, server]) expect(doc.getText('text').toString()).toBe('buy milk and eggs')

  let errors = 0
  page.doc.onError(() => errors++)
  await page.loseConnection()
  text.delete(0, 4)
  page.reconnect('refused')
  await exchange(page)
  for (const doc of [page.doc, server]) expect(doc.getText('text').toString()).toBe('buy milk and eggs')
  expect(errors).toBe(1)
})

test('an edit made without a connection is undone at once where it is too large', async () => {
  const server = new PageDoc('room', 'doc')
  const page = openPage(server)
  let errors = 0
  page.doc.onError(() => errors++)
  await page.loseConnection()
  page.connection.channel.isClosed = true
  const text = page.doc.getText('text')
  text.insert(0, 'milk')
  text.insert(4, 'x'.repeat(2 * MAX_BYTES))
  await Promise.resolve()
  expect([text.toString(), errors]).toEqual(['milk', 1])
  text.insert(4, ' and eggs')
  page.reconnect('asked')
  await exchange(page)
  for (const doc of [page.doc, server]) expect(doc.getText('text').toString()).toBe('milk and eggs')
  expect(errors).toBe(1)
})

test('a page keeps its doc where a server that lost it accepts no message as large', async () => {
  const server = new PageDoc('room', 'doc')
  const page = openPage(server)
  const photos = page.doc.getArray<string>('photos')
  for (const photo of ['a', 'b']) photos.push([photo.repeat(0.6 * MAX_BYTES)])
  await exchange(page)
  await page.loseConnection()
  vi.spyOn(console, 'error').mockImplementationOnce(() => {})
  expect(page.reconnect('asked', new PageDoc('room', 'doc'))).toBe(false)
  expect(photos.length).toBe(2)
  photos.push(['c'])
  page.reconnect('asked', server)
  await exchange(page)
  expect(server.getArray('photos').toArray()).toEqual(photos.toArray())
})

test('a page that is not allowed to edit is told once, and not again when it opens the doc again', async () => {
  const page = openPage(new PageDoc('room', 'doc'))
  page.may.edit = false
  let errors = 0
  page.doc.onError(() => errors++)
  page.doc.getText('text').insert(0, 'milk')
  await exchange(page)
  await page.loseConnection()
  page.reconnect('asked')
  await exchange(page)
  expect(errors).toBe(1)
})

test('typing into a text whose file was refused holds back no later edit', async () => {
  const server = new PageDoc('room', 'doc')
  const page = openPage(server)
  page.may.edit = false
  Y.applyUpdate(page.doc, savedCopy(1, 1))
  const refused = page.doc.getArray<Y.Text>('cards').get(0)
  await exchange(page)

  page.may.edit = true
  refused.insert(0, 'a')
  await exchange(page)
  await page.loseConnection()
  page.connection.channel.isClosed = true
  refused.insert(0, 'b')
  await exchange(page)
  page.doc.getText('text').insert(0, 'later')
  page.reconnect('applied')
  await exchange(page)
  expect(server.getText('text').toString()).toBe('later')
})

test('a page that keeps old versions still has what it deleted', async () => {
  const page = openPage(new PageDoc('room', 'doc'), 'applied')
  page.undoManager.destroy()
  page.doc.gc = false
  const text = page.doc.getText('text')
  text.insert(0, 'version one')
  const snapshot = Y.snapshot(page.doc)
  text.delete(0, 8)
  await exchange(page)
  expect(Y.createDocFromSnapshot(page.doc, snapshot).getText('text').toString()).toBe('version one')
})

test('the rule and the server both see the waiting edits together', async () => {
  const server = new PageDoc('room', 'doc')
  const checked: string[] = []
  const seen: string[] = []
  server.onChange(() => seen.push(server.getText('text').toString()))
  const { channel, toServer } = openConnection(server, 'asked', (after) => {
    checked.push(after.getText('text').toString())
    return true
  })
  const doc = new PageDoc('room', 'doc')
  new PageEdits(doc, channel, 'asked')
  const text = doc.getText('text')
  text.insert(0, 'sugar')
  text.delete(0, 5)
  text.insert(0, 'milk')
  await Promise.all([toServer.deliver(), toServer.deliver(), toServer.deliver()])
  expect(checked).toEqual(['milk'])
  expect(seen).toEqual(checked)
})

test('an edit of a page that builds on one the server lacks is dropped', async () => {
  const server = new PageDoc('room', 'doc')
  const page = openPage(server)
  const other = new Y.Doc()
  append(other, 'milk')
  void page.connection.channel.sendBinary(editMessage(append(other, ' and eggs')))
  await exchange(page)
  expect([...Y.encodeStateAsUpdate(server)]).toEqual([0, 0])
})

test('an edit of another server waits for the one of a page that it builds on', async () => {
  const server = new PageDoc('room', 'doc')
  const page = openPage(server)
  page.doc.getMap('map').set('title', 'Shopping')
  await exchange(page)
  append(page.doc, 'milk')
  const other = new Y.Doc()
  Y.applyUpdate(other, Y.encodeStateAsUpdate(page.doc))
  Y.applyUpdate(server, append(other, ' and eggs'), Servers)
  await exchange(page)
  expect(server.getText('text').toString()).toBe('milk and eggs')
})

/** Returns the edit. */
function append(doc: Y.Doc, value: string): Uint8Array {
  const before = Y.encodeStateVector(doc)
  const text = doc.getText('text')
  text.insert(text.length, value)
  return Y.encodeStateAsUpdate(doc, before)
}

type Page = ReturnType<typeof openPage>

/** A page that has the doc open. */
function openPage(server: PageDoc, edits: Edits = 'asked') {
  const may = { edit: true }
  const doc = new PageDoc('room', 'doc')
  doc.onError(() => {})
  const connection = openConnection(server, edits, () => may.edit)
  const pageEdits = new PageEdits(doc, connection.channel, edits)
  connection.toPage.listen((message) => pageEdits.receive(message))
  return {
    doc,
    may,
    connection,
    ...useDoc(doc),
    /** What was on its way is lost, except what Yjs threw away already where edits aren't refused. */
    async loseConnection() {
      const { channel, toServer, toPage } = this.connection
      if (edits === 'applied') await exchange(this)
      channel.isConnected = false
      for (const { queue } of [toServer, toPage]) queue.length = 0
    },
    reconnect(newEdits: Edits, newServer = server) {
      edits = newEdits
      server = newServer
      this.connection.serverChannel.isClosed = true
      const update = Y.encodeStateAsUpdate(server)
      this.connection = openConnection(server, edits, () => may.edit)
      this.connection.toPage.listen((message) => pageEdits.receive(message))
      const isSynced = pageEdits.reconnect(this.connection.channel, edits, update)
      if (isSynced) Y.applyUpdate(doc, update, this.connection.channel)
      return isSynced
    },
  }
}

/** The two ends of a channel, and what is on its way in each direction. */
function openConnection(server: PageDoc, edits: Edits, mayEdit: (after: Y.Doc) => boolean) {
  const toServer = new Direction()
  const toPage = new Direction()
  const serverChannel = {
    isClosed: false,
    async sendBinary(message: Uint8Array) {
      if (channel.isConnected) toPage.queue.push(message)
    },
    listenBinary: (listener: Listener) =>
      toServer.listen(async (message) => {
        applied = undefined
        await listener(message)
        if (edits === 'asked' && applied) expect(applied).toEqual(proposed)
      }),
    abort() {},
    _abortFromCallback() {},
    close: async () => null,
  }
  // What the rule read, and what the doc then was
  let proposed: unknown
  let applied: unknown
  const ask = ({ after }: { after: Y.Doc }) => {
    proposed = contentOf(after)
    return mayEdit(after)
  }
  const permissions = { applied: { edit: true }, asked: { edit: ask }, refused: {} }
  const noCarets = { onCaret() {}, onWatch() {}, metaOf: () => undefined }
  const serverEnd = new ConnectedPage(new ReceivedEdits(server), serverChannel, permissions[edits], noCarets)
  serverEnd.listen(Promise.resolve(true))
  server.on('beforeObserverCalls', ({ origin }: Y.Transaction) => {
    if (origin === serverEnd || origin === Servers) applied = contentOf(server)
  })
  const channel = {
    isClosed: false,
    isConnected: true,
    _assertFits(message: Uint8Array) {
      if (message.byteLength > MAX_BYTES) throw new Error('Too large')
    },
    sendBinary(message: Uint8Array) {
      if (this.isClosed) throw new Error('Closed')
      this._assertFits(message)
      if (this.isConnected) toServer.queue.push(message)
      return Promise.resolve()
    },
  }
  return { channel, serverChannel, serverEnd, toServer, toPage }
}

/** What an app does with a doc: an editor that follows its text, cards that it shows, a rule of its own, and an undo
 *  button. */
function useDoc(doc: PageDoc) {
  const text = doc.getText('text')
  const cards = doc.getArray<Y.Text>('cards')
  const editor = new Y.Doc().getText()
  const shown: { cards: Y.Text[]; earlier: Y.Text[] } = { cards: [], earlier: [] }
  text.observe(({ delta }) => editor.applyDelta(delta, { sanitize: false }))
  cards.observe(() => {
    if (cards.length > MAX_CARDS) cards.delete(MAX_CARDS, cards.length - MAX_CARDS)
    shown.earlier.push(...shown.cards)
    shown.cards = Array.from({ length: cards.length }, (_, i) => cards.get(i))
  })
  const undoManager = new Y.UndoManager([text, doc.getMap('map'), cards], { captureTimeout: 0 })
  return { editor, shown, undoManager }
}

/** Delivers the page's edits, and then the server's answers. */
async function exchange({ connection: { toServer, toPage } }: { connection: Page['connection'] }): Promise<void> {
  while (toServer.queue.length > 0) await toServer.deliver()
  while (toPage.queue.length > 0) await toPage.deliver()
}

type Listener = (message: Uint8Array) => unknown

/** Delivers its messages in order, one at a time. */
class Direction {
  readonly queue: Uint8Array[] = []
  private listener: Listener = () => {}

  listen(listener: Listener) {
    this.listener = listener
    return Object.assign(() => {}, { opened: Promise.resolve() })
  }

  async deliver(): Promise<void> {
    const message = this.queue.shift()
    if (message) await this.listener(message)
  }
}

function edit({ doc, shown, undoManager }: Page, value: string, random: () => number): void {
  const text = doc.getText('text')
  const map = doc.getMap<string>('map')
  const cards = doc.getArray<Y.Text>('cards')
  const key = pick(['a', 'b', 'c'], random)
  const position = Math.floor(random() * text.length)
  const card = Math.floor(random() * cards.length)
  const edits = [
    () => text.insert(position, value),
    () => text.delete(position, Math.min(3, text.length - position)),
    () => text.format(position, Math.min(5, text.length - position), { bold: true }),
    () => map.set(key, value),
    () => map.delete(key),
    () => cards.insert(0, [new Y.Text(value)]),
    () => cards.length > 0 && cards.delete(card),
    () => shown.cards[card]?.insert(0, value),
    () => shown.earlier.length > 0 && pick(shown.earlier, random).insert(0, value),
    () => Y.applyUpdate(doc, savedCopy(pick([1, 2, 3], random), pick([1, 2, 3], random))),
    () => undoManager.undo(),
    () => undoManager.redo(),
  ]
  pick(edits, random)()
}

/** What a page may load into the doc, for example from a file that an earlier page saved after each of its edits. */
function savedCopy(id: number, edits: number): Uint8Array {
  const doc = new Y.Doc()
  doc.clientID = id
  doc.getArray('cards').push([new Y.Text(`copy ${id} `)])
  const text = doc.getText('text')
  for (let i = 0; i < edits; i++) text.insert(text.length, `copy ${id} `)
  return Y.encodeStateAsUpdate(doc)
}

function tagsOf(card: Y.Map<unknown>): Y.Array<string> {
  const tags = card.get('tags')
  if (!(tags instanceof Y.Array)) throw new Error('Expected the tags of a card')
  return tags
}

function contentOf(doc: Y.Doc): unknown {
  const cards = doc.getArray<Y.Text>('cards').map((card) => card.toDelta())
  return { text: doc.getText('text').toDelta(), map: doc.getMap('map').toJSON(), cards }
}

/** Each character with its format: Yjs may give the same text in more or fewer pieces. */
function charactersOf(text: Y.Text): unknown[] {
  const pieces: { insert: string; attributes?: object }[] = text.toDelta()
  return pieces.flatMap(({ insert, attributes }) => [...insert].map((character) => ({ character, ...attributes })))
}

function pick<T>(values: T[], random: () => number): T {
  const value = values[Math.floor(random() * values.length)]
  if (value === undefined) throw new Error('Expected a value to pick')
  return value
}

/** The same numbers in each run (mulberry32). */
function randomOf(seed: number): () => number {
  let state = seed
  return () => {
    state = (state + 0x6d2b79f5) | 0
    let mixed = Math.imul(state ^ (state >>> 15), 1 | state)
    mixed = (mixed + Math.imul(mixed ^ (mixed >>> 7), 61 | mixed)) ^ mixed
    return ((mixed ^ (mixed >>> 14)) >>> 0) / 4294967296
  }
}
