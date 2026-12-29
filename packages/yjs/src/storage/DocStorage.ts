export { DocStorage }

import { handleCallbackBug, raceTimeout } from 'telefunc/__internal'
import * as Y from 'yjs'
import { holdsMore, snapshotOf } from '../shared/compare.js'
import type { AppStore } from './AppStore.js'

const SAVE_AFTER_MS = 2_000
const TRY_AGAIN_AT_MOST_MS = 60_000
/** `Doc.close()` waits long enough for a save, and for the load and the save after it. */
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
  /** Whether the app had the doc as this server opened it. If it has it no longer, the doc was deleted. */
  private wasStored = false
  /** When the first edit was made that the store may lack. */
  private unsavedSince: number | null = null
  /** Saves until nothing is left to save. */
  private running: Promise<void> | null = null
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

  /** Loads the doc as this server opens it. False where the app deleted it meanwhile. */
  async open(): Promise<boolean> {
    const isThere = await this.load()
    this.wasStored = this.stored !== null
    return isThere
  }

  /** Gives the doc what is stored of it. False where the app deleted it. */
  private async load(): Promise<boolean> {
    const bytes = await raceTimeout(this.store.load(), TIME_LIMIT_MS, () => {
      throw new Error('[@telefunc/yjs] Doc.open() load took over 30 seconds')
    })
    if (!bytes) return !this.wasStored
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
    this.isUrgent = this.isBusy
    this.endPause()
    this.saveSoon()
    await this.saved()
  }

  /** The doc closes: saves at once what isn't saved. `Doc.close()` waits for a save that begins within the time limit. */
  async stop(): Promise<void> {
    this.isUrgent = true
    this.endPause()
    this.saveSoon()
    const timer = setTimeout(() => this.beginNoMore(), TIME_LIMIT_MS)
    await this.running
    clearTimeout(timer)
    this.beginNoMore()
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
      try {
        await this.save()
        tryAgainAfter = SAVE_AFTER_MS
        if (this.unsavedSince !== null) await this.pause(this.unsavedSince + SAVE_AFTER_MS - Date.now())
      } catch (error) {
        handleCallbackBug(error)
        this.unsavedSince ??= Date.now()
        await this.pause(tryAgainAfter)
        tryAgainAfter = Math.min(2 * tryAgainAfter, TRY_AGAIN_AT_MOST_MS)
      }
    }
    this.running = null
    this.isUrgent = false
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
