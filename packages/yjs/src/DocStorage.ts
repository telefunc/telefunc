export { DocStorage }

import { handleCallbackBug, markHandled } from 'telefunc/__internal'
import * as Y from 'yjs'
import type { AppStore } from './AppStore.js'
import { holdsMore, snapshotOf } from './compare.js'
import { DocLife, NOTHING } from './DocLife.js'

const SAVE_AFTER_MS = 2_000
const TRY_AGAIN_AT_MOST_MS = 60_000

type Owner = {
  /** The doc was closed for everyone. */
  onClosed: () => void
  /** Every edit is saved. */
  onSaved: () => void
}
/** `unkept`: the edits in the doc that neither the life nor the app's store has. */
type Joined = { life: DocLife; unkept: Uint8Array[] }

/** Keeps what is edited in a server's doc: each edit at once in the doc's life, and the whole doc now and then in the
 *  app's store. The class is the origin of what is applied to the doc from there. */
class DocStorage {
  private life: DocLife
  private unkept: Uint8Array[]
  /** Resolves once the life was given the edits made before. */
  private kept: Promise<void> = Promise.resolve()
  /** Whether there may be an edit that the last save lacks. */
  private hasUnsaved = false
  /** From an edit until everything is saved. */
  private isBusy = false
  /** How many saves took too long and may still end. */
  private lateSaves = 0
  private isOver = false
  private endPause = () => {}

  private constructor(
    private readonly doc: Y.Doc,
    private readonly store: AppStore,
    private readonly owner: Owner,
    { life, unkept }: Joined,
  ) {
    this.life = life
    this.unkept = unkept
    if (unkept.length > 0 || life.unsaved.length > 0) this.saveSoon()
  }

  /** Gives `doc` what is stored of it. `null` where it is being closed, or the app deleted it. */
  static async open(doc: Y.Doc, store: AppStore, owner: Owner): Promise<DocStorage | null> {
    const joined = await joinLife(doc, store)
    if (!joined) return null
    return new DocStorage(doc, store, owner, joined)
  }

  /** Whether the app's store may lack an edit. */
  get isSaving(): boolean {
    return this.isBusy || this.lateSaves > 0
  }

  /** An edit of a page here, or of the app's code. */
  keep(edit: Uint8Array): void {
    this.unkept.push(edit)
    // Where it fails, the next save tries again
    this.kept = markHandled(this.keepEdits(this.kept))
    this.saveSoon()
  }

  /** One write at a time: the edits made meanwhile go together in the next. */
  private async keepEdits(before: Promise<void>): Promise<void> {
    await before.catch(() => {})
    const { length } = this.unkept
    if (length === 0) return
    if (await this.life.keep(Y.mergeUpdates(this.unkept))) this.unkept.splice(0, length)
  }

  /** There is an edit, made here or on another server: one of the servers saves it. */
  saveSoon(): void {
    this.hasUnsaved = true
    if (!this.isBusy) void this.saveEdits()
  }

  /** The last page left, and the server may be stopped soon. */
  saveNow(): void {
    this.endPause()
  }

  private async saveEdits(): Promise<void> {
    this.isBusy = true
    let wait = SAVE_AFTER_MS
    while (this.hasUnsaved || this.unkept.length > 0) {
      await this.pause(wait)
      if (this.isOver) return
      this.hasUnsaved = false
      try {
        await this.save()
        wait = SAVE_AFTER_MS
      } catch (error) {
        handleCallbackBug(error)
        this.hasUnsaved = true
        wait = Math.min(2 * wait, TRY_AGAIN_AT_MOST_MS)
      }
    }
    this.isBusy = false
    this.owner.onSaved()
  }

  private pause(ms: number): Promise<void> {
    return new Promise((resolve) => {
      const timer = setTimeout(resolve, ms)
      this.endPause = () => {
        clearTimeout(timer)
        resolve()
      }
    })
  }

  private async save(): Promise<void> {
    this.kept = this.keepEdits(this.kept)
    await this.kept
    if (this.life.mayBeDeleted) {
      if ((await this.store.load()) === 'deleted') return this.owner.onClosed()
      this.life.mayBeDeleted = false
    }
    const outcome = await this.life.save(
      (unsaved) => this.write(unsaved),
      (writing) => void this.saveAfter(writing),
    )
    if (outcome === 'busy') this.hasUnsaved = true
    if (outcome === 'over') await this.goOn()
  }

  private async write(unsaved: Uint8Array[]): Promise<void> {
    // A server that is gone may have kept an edit without telling the others
    for (const edit of unsaved) Y.applyUpdate(this.doc, edit, DocStorage)
    await this.store.save(Y.encodeStateAsUpdate(this.doc))
  }

  /** A save that took too long may still end, and replace what was saved meanwhile: the doc is saved again after it. */
  private async saveAfter(late: Promise<void>): Promise<void> {
    this.lateSaves++
    await late.catch(() => {})
    this.lateSaves--
    this.keep(NOTHING)
  }

  /** The life is over. Where the store only lost it, a new one begins with what this server's doc holds. */
  private async goOn(): Promise<void> {
    if (await this.life.wasClosed()) return this.owner.onClosed()
    const joined = await joinLife(this.doc, this.store)
    if (!joined) return this.owner.onClosed()
    this.life = joined.life
    this.unkept.push(...joined.unkept)
    this.hasUnsaved = true
  }

  async leave(): Promise<void> {
    this.isOver = true
    this.endPause()
    await this.life.leave()
  }
}

async function joinLife(doc: Y.Doc, store: AppStore): Promise<Joined | null> {
  const life = await DocLife.open(doc.guid)
  if (!life) return null
  try {
    const loaded = await store.load()
    if (loaded === 'deleted') {
      await life.leave()
      return null
    }
    const stored = Y.mergeUpdates([loaded ?? NOTHING, ...life.unsaved])
    const unkept = missingIn(stored, doc)
    Y.applyUpdate(doc, stored, DocStorage)
    return { life, unkept }
  } catch (error) {
    await life.leave()
    throw error
  }
}

/** What `doc` holds and `stored` lacks: edits that this server got before it opened the doc. */
function missingIn(stored: Uint8Array, doc: Y.Doc): Uint8Array[] {
  if (doc.store.clients.size === 0) return []
  const snapshot = snapshotOf(stored)
  if (!holdsMore(doc, snapshot)) return []
  return [Y.encodeStateAsUpdate(doc, Y.encodeStateVector(snapshot.sv))]
}
