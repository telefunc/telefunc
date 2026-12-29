import { afterEach, beforeEach, expect, test, vi } from 'vitest'
import * as Y from 'yjs'
import { AppStore } from './AppStore.js'
import { DocStorage } from './DocStorage.js'

const SAVE_TAKES_MS = 1_000

beforeEach(() => void vi.useFakeTimers())
afterEach(() => void vi.useRealTimers())

test('an edit made during a save is saved right after it, once the last page left', async () => {
  const { storage, saved, write } = openStorage()
  write('Milk')
  await vi.advanceTimersByTimeAsync(2_000)
  write(', eggs')
  void storage.saveNow()
  await vi.advanceTimersByTimeAsync(SAVE_TAKES_MS)
  expect(saved).toEqual(['Milk'])
  await vi.advanceTimersByTimeAsync(SAVE_TAKES_MS)
  expect(saved).toEqual(['Milk', 'Milk, eggs'])
})

function openStorage() {
  const doc = new Y.Doc()
  const text = doc.getText()
  const saved: string[] = []
  let stored: Uint8Array | null = null
  const store = new AppStore({
    load: () => stored,
    async save(bytes) {
      const words = text.toString()
      await new Promise((resolve) => setTimeout(resolve, SAVE_TAKES_MS))
      stored = bytes
      saved.push(words)
    },
  })
  const storage = new DocStorage(doc, store, {
    isSaver: () => true,
    mayStillSave: async () => true,
    onOutdatedSave() {},
    onDeleted() {},
  })
  const write = (words: string) => {
    text.insert(text.length, words)
    storage.changed()
  }
  return { storage, saved, write }
}
