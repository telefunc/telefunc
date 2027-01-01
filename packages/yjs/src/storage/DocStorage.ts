export { DocStorage }

import { createDeferred, type Deferred, handleCallbackBug, raceTimeout } from 'telefunc/__internal'
import * as Y from 'yjs'
import { holdsMore, snapshotOf } from '../shared/compare.js'
import type { AppStore } from './AppStore.js'

const SAVE_AFTER_MS = 2_000
const TRY_AGAIN_AT_MOST_MS = 60_000
/** For a load, for a save, and for the last save of a doc that closed. */
const TIME_LIMIT_MS = 30_000

type Owner = {
  /** Whether it is this server that saves the doc. */
  isSaver: () => boolean
  /** Asked right before a save: whether it still is, and a `Doc.close()` would wait for the save. */
  mayStillSave: () => Promise<boolean>
  /** A save ended that may have replaced a newer one of another server. */
  onOutdatedSave: () => void
  /** The app deleted what it had stored. */
  onDeleted: () => void
}

/** Keeps a doc in the app's store, on the server that saves it. The class is the origin of what `load` brings to the
 *  doc. */
class DocStorage {
  /** What the store held last, all of which the doc holds too. */
  private stored: Uint8Array | null = null
  /** When the first edit was made that the store may lack. */
  private unsavedSince: number | null = null
  /** Saves until nothing is left to save. */
  private running: Promise<void> | null = null
  /** Settles as the next save does, for `trySave()`. */
  private next: Deferred<void> | null = null
  /** Whether the next save shouldn't wait. */
  private isUrgent = false
  /** The saves that took too long and may still end. */
  private readonly late = new Set<Promise<void>>()
  private isStopped = false
  private endPause = () => {}

  constructor(
    private readonly doc: Y.Doc,
    private readonly store: AppStore,
    private readonly owner: Owner,
  ) {}

  /** Gives the doc what is stored of it. False where the app deleted it. */
  async load(): Promise<boolean> {
    const bytes = await raceTimeout(this.store.load(), TIME_LIMIT_MS, () => {
      throw new Error('[@telefunc/yjs] Doc.open() load took over 30 seconds')
    })
    if (!bytes) return this.stored === null
    if (isSame(bytes, this.stored)) return true
    Y.applyUpdate(this.doc, bytes, DocStorage)
    this.stored = bytes
    return true
  }

  get isSaving(): boolean {
    return this.running !== null || this.late.size > 0
  }

  /** Whether the store may lack an edit. */
  get isBusy(): boolean {
    return this.unsavedSince !== null || this.isSaving
  }

  /** The store may lack an edit, whoever made it. */
  changed(): void {
    this.unsavedSince ??= Date.now()
    this.saveSoon()
  }

  /** Saves what isn't saved, where this server is the one that saves. */
  saveSoon(): void {
    if (!this.running && this.mustSave) this.running = this.saveEdits()
  }

  /** Resolves once everything is saved, and no save is under way. */
  async saved(): Promise<void> {
    await this.running
    await Promise.all(this.late)
  }

  /** The last page left, and the server may be stopped soon: saves at once. */
  async saveNow(): Promise<void> {
    this.hurry()
    await this.saved()
  }

  /** The doc is to close: saves at once what isn't saved, and throws where that fails, to be saved later. */
  async trySave(): Promise<void> {
    do {
      if (this.late.size > 0) {
        await raceTimeout(Promise.all(this.late), TIME_LIMIT_MS, () => {
          throw new Error('[@telefunc/yjs] A previous save is still running after another 30 seconds')
        })
      }
      this.hurry()
      if (!this.running) break
      this.next ??= createDeferred()
      await this.next.promise
    } while (this.late.size > 0)
    if (this.unsavedSince !== null && !this.owner.isSaver()) {
      throw new Error('[@telefunc/yjs] The host changed before this server could save the document')
    }
  }

  /** The doc closes: saves at once what isn't saved. `Doc.close()` waits for a save that begins within the time limit. */
  async stop(): Promise<void> {
    this.hurry()
    const timer = setTimeout(() => this.beginNoMore(), TIME_LIMIT_MS)
    await this.saved()
    clearTimeout(timer)
    this.beginNoMore()
  }

  private hurry(): void {
    this.isUrgent = this.isBusy
    this.endPause()
    this.saveSoon()
  }

  private beginNoMore(): void {
    this.isStopped = true
    this.endPause()
  }

  private get mustSave(): boolean {
    return this.unsavedSince !== null && !this.isStopped && this.owner.isSaver()
  }

  private async saveEdits(): Promise<void> {
    let tryAgainAfter = SAVE_AFTER_MS
    await this.pause(SAVE_AFTER_MS)
    while (this.mustSave) {
      this.isUrgent = false
      const { next } = this
      this.next = null
      try {
        await this.save()
        next?.resolve()
        tryAgainAfter = SAVE_AFTER_MS
        if (this.unsavedSince !== null) await this.pause(this.unsavedSince + SAVE_AFTER_MS - Date.now())
      } catch (error) {
        next?.reject(error)
        handleCallbackBug(error)
        this.unsavedSince ??= Date.now()
        await this.pause(tryAgainAfter)
        tryAgainAfter = Math.min(2 * tryAgainAfter, TRY_AGAIN_AT_MOST_MS)
      }
    }
    this.running = null
    this.isUrgent = false
    this.next?.resolve()
    this.next = null
  }

  private async pause(ms: number): Promise<void> {
    if (this.isUrgent || this.isStopped) return
    await new Promise<void>((resolve) => {
      const timer = setTimeout(resolve, ms)
      this.endPause = () => {
        clearTimeout(timer)
        resolve()
      }
    })
  }

  private async save(): Promise<void> {
    const { stored } = this
    if (!(await this.load())) {
      this.unsavedSince = null
      this.owner.onDeleted()
      return
    }
    const isNew = this.stored !== stored
    if (isNew && this.stored && !holdsMore(this.doc, snapshotOf(this.stored))) {
      this.unsavedSince = null
      return
    }
    if (!(await this.owner.mayStillSave())) {
      this.unsavedSince = Date.now()
      return
    }
    this.unsavedSince = null
    const bytes = Y.encodeStateAsUpdate(this.doc)
    const saving = this.store.save(bytes)
    await raceTimeout(saving, TIME_LIMIT_MS, () => {
      const late = this.saveAfter(saving)
      this.late.add(late)
      void late.then(() => this.late.delete(late))
      throw new Error('[@telefunc/yjs] Doc.open() save took over 30 seconds, so it runs again')
    })
    this.stored = bytes
    if (!this.owner.isSaver()) this.owner.onOutdatedSave()
  }

  /** A save that took too long may still end, and replace what was saved meanwhile: the doc is saved again after it. */
  private async saveAfter(saving: Promise<void>): Promise<void> {
    await saving.catch(() => {})
    if (this.owner.isSaver()) this.changed()
    else this.owner.onOutdatedSave()
  }
}

function isSame(bytes: Uint8Array, other: Uint8Array | null): boolean {
  if (bytes.byteLength !== other?.byteLength) return false
  return bytes.every((byte, i) => byte === other[i])
}
