import { expect, test } from 'vitest'
import * as Y from 'yjs'
import { AppStore } from './AppStore.js'
import { DocStorage } from './DocStorage.js'

test('an edit made during a save is saved right after it, once the last page left', async () => {
  const doc = new Y.Doc()
  const text = doc.getText()
  const saved: string[] = []
  const started = Promise.withResolvers<void>()
  const finish = Promise.withResolvers<void>()
  let stored: Uint8Array | null = null
  const store = new AppStore({
    load: () => stored,
    async save(bytes) {
      started.resolve()
      await finish.promise
      stored = bytes
      const copy = new Y.Doc()
      Y.applyUpdate(copy, bytes)
      saved.push(copy.getText().toString())
    },
  })
  const storage = new DocStorage(doc, store, {
    isSaver: () => true,
    mayStillSave: async () => true,
    onOutdatedSave() {},
    onDeleted() {},
  })

  text.insert(0, 'Milk')
  storage.changed()
  void storage.saveNow()
  await started.promise
  text.insert(text.length, ', eggs')
  storage.changed()
  const saving = storage.saveNow()
  finish.resolve()
  await saving
  expect(saved).toEqual(['Milk', 'Milk, eggs'])
}, 1_000)

test('a doc that the app deleted stays deleted, also one that was new when it was opened', async () => {
  const doc = new Y.Doc()
  let stored: Uint8Array | null = null
  let isDeleted = false
  const store = new AppStore({
    load: () => stored,
    save(bytes) {
      stored = bytes
    },
  })
  const storage = new DocStorage(doc, store, {
    isSaver: () => true,
    mayStillSave: async () => true,
    onOutdatedSave() {},
    onDeleted: () => (isDeleted = true),
  })
  const save = async (text: string) => {
    doc.getText().insert(0, text)
    storage.changed()
    await storage.saveNow()
  }

  await storage.load()
  await save('Milk')
  expect(stored).not.toBe(null)
  stored = null
  await save('eggs, ')
  expect({ stored, isDeleted }).toEqual({ stored: null, isDeleted: true })
}, 1_000)
