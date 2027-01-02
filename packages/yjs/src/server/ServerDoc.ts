export { HOME, ServerDoc }

import { RoomError } from '@telefunc/room'
import type { PartEnd } from '@telefunc/room/__internal/server'
import { NetworkError } from 'telefunc'
import { getOrCreate, handleCallbackBug, hostLocal, markHandled, Tick, unrefTimer } from 'telefunc/__internal'
import * as Y from 'yjs'
import type { Caret } from '../carets/carets.js'
import { ServerCarets } from '../carets/ServerCarets.js'
import { holdsMore, missingIn } from '../shared/compare.js'
import { assertUsage } from '../shared/assertUsage.js'
import { SERVER_FELL_BEHIND } from '../shared/contracts.js'
import { editMessage } from '../shared/pageMessages.js'
import { DocStorage } from '../storage/DocStorage.js'
import { ConnectedPage, type ServerChannel } from './ConnectedPage.js'
import type { Doc, DocHome } from './Doc.js'
import { HeldDocs } from './HeldDocs.js'
import { ReceivedEdits } from './ReceivedEdits.js'
import type { DocPermissions } from './permissions.js'
import { Servers } from './Servers.js'

/** `page` names the page, as it does for the rooms it was returned. */
type PageConnection = { page: string; channel: ServerChannel; held: Doc }
/** An edit, and where it came from: a page, a doc of the app, `Servers` or `DocStorage`. */
type Edit = { update: Uint8Array; origin: unknown }

const HOME: unique symbol = Symbol.for('telefunc.yjs.home')
const SERVER_DOCS = Symbol.for('telefunc.yjs.serverDocs')
/** How long a doc waits for a telefunction to return it. */
const UNUSED_MS = 10_000

/** A server's one copy of a doc: from the first `Doc.open()` until no page here has it open and its edits are in good
 *  hands. It sends them to the pages and to the other servers, once per tick. */
class ServerDoc {
  private readonly doc = new Y.Doc()
  private readonly receivedEdits = new ReceivedEdits(this.doc)
  /** Settles once the doc holds what is stored of it and what the other servers have. */
  readonly opening: Promise<void>
  private isOpening = true
  /** Resolves once this copy has the edits made while it opened, in docs that the app kept. */
  private keptEdit: Promise<unknown> | null = null
  private readonly pages = new Set<ConnectedPage>()
  private readonly heldDocs = new HeldDocs()
  private edits: Edit[] = []
  private readonly tick = new Tick(() => this.flush())
  private readonly carets = new ServerCarets()
  private readonly stopFollowing: () => void
  private readonly servers: Servers
  private readonly storage: DocStorage | null = null
  private isLeaving = false
  /** Whether it saves the doc itself, whoever hosts it. */
  private isAlone = false
  private hasEnded = false
  private unusedTimer: ReturnType<typeof setTimeout> | undefined

  /** This server's copy, shared by every call of `Doc.open()`. */
  static getOrCreate(home: DocHome): ServerDoc {
    const copies = copiesHere()
    return getOrCreate(copies, keyOf(home), () => new ServerDoc(home, copies))
  }

  static async saveBeforeLeave(held: Doc): Promise<void> {
    // The app may still hold the edited doc after this server let go of its copy.
    const home = held[HOME]
    const copy = ServerDoc.getOrCreate(home)
    try {
      await copy.opening
    } catch (error) {
      // The host has the edits an idle copy let go of, and the room waits for it to save.
      if (home.edits === 'included' && error instanceof RoomError && error.code === 'ROOM_CLOSED') return
      throw error
    }
    if (!copy.include(held)) return
    if (copy.servers.isHost) return await copy.save()
    await copy.handIn()
    if (!copy.storage) return
    try {
      if (await copy.servers.requestSave()) return
      if (held.isClosed) throw new Error('[@telefunc/yjs] The doc closed with edits unconfirmed')
      // The last page may have left too, so we need the copy the app still holds.
      home.edits = 'pending'
      await ServerDoc.saveBeforeLeave(held)
    } catch (error) {
      // No later call can save the edits of a doc that closed.
      if (held.isClosed && home.edits === 'included' && error instanceof Error) home.edits = error
      throw error
    }
  }

  private async handIn(): Promise<void> {
    await this.keptEdit
    this.flush()
    const { isOpening, servers } = this
    if (isOpening || servers.isHost || !servers.isAhead) return
    await servers.agree()
  }

  /** Flushes pending edits and waits for storage. */
  private async save(): Promise<void> {
    try {
      await this.opening
    } catch (error) {
      // A load that failed before anyone edited the doc leaves nothing to save.
      if (this.edits.length || this.keptEdit || this.storage?.isBusy) throw error
      return
    }
    await this.keptEdit
    this.flush()
    await this.storage?.trySave()
  }

  private constructor(
    private readonly home: DocHome,
    private readonly copies: Map<string, ServerDoc>,
  ) {
    this.servers = new Servers(this.doc, this.carets, {
      onHost: () => this.storage?.saveSoon(),
      onSaveAgain: () => this.storage?.changed(),
      onCarets: () => this.tick.due(),
      handIn: () => this.handIn(),
      save: () => this.save(),
      isSaved: () => !this.isOpening && this.storage?.isBusy === false,
      onEnd: (cause) => void this.endAs(cause),
    })
    if (home.store) {
      this.storage = new DocStorage(this.doc, home.store, {
        isSaver: () => this.isSaver,
        mayStillSave: async () => this.isAlone || (await this.servers.mayStillSave()),
        onOutdatedSave: () => void this.servers.tellSaveAgain(),
        onDeleted: () => void this.closeForAll(),
      })
    }
    this.doc.on('update', (update: Uint8Array, origin: unknown) => this.onUpdate(update, origin))
    this.stopFollowing = home.room.onChange(() => {
      this.carets.namesChanged()
      this.tick.due()
    })
    this.opening = markHandled(this.open())
  }

  private async open(): Promise<void> {
    const { servers, storage } = this
    try {
      if (!(await servers.open(this.home.room, this.home.name))) return
      let hasLoadedAsHost: boolean
      do {
        // Until this server hosted the doc, the one before it may have saved
        hasLoadedAsHost = servers.isHost
        if (storage && !(await storage.load())) return await this.closeForAll()
        await servers.agree()
      } while (servers.isHost && !hasLoadedAsHost)
    } catch (error) {
      this.abortPages()
      this.end()
      void this.leave()
      throw error
    }
    this.isOpening = false
    this.flush()
    storage?.saveSoon()
    this.unusedTimer = unrefTimer(setTimeout(() => void this.endIfUnused(), UNUSED_MS))
  }

  edit(held: Doc, update: Uint8Array): void {
    if (!this.isOpening) {
      this.include(held, update)
      return
    }
    this.keptEdit = this.opening.then(() => this.include(held))
    this.keptEdit.catch(handleCallbackBug)
  }

  /** A doc the app kept after the last page left may have missed a close. */
  include(held: Doc, update?: Uint8Array): boolean {
    if (held.isDestroyed) return false
    const home = held[HOME]
    const closes = this.servers.closes
    home.closes ??= closes
    if (this.hasEnded || closes === null || home.closes !== closes) {
      if (home.edits === 'pending') {
        home.edits = new Error(`The document "${home.name}" closed before this edit could be saved.`)
        held._close(home.edits)
      } else {
        held._close(null)
      }
      return false
    }
    assertUsage(
      (this.storage === null) === (home.store === null),
      'Doc.open() should be given `load` and `save` in every call for a doc, or in none',
    )
    const hadContent = held.store.clients.size > 0
    const isNew = this.heldDocs.add(held, this.doc)
    if (isNew && hadContent) update = Y.encodeStateAsUpdate(held)
    if (update) Y.applyUpdate(this.doc, update, held)
    if (home.edits === 'pending') home.edits = 'included'
    return true
  }

  private onUpdate(update: Uint8Array, origin: unknown): void {
    if (this.hasEnded) return
    this.heldDocs.apply(update, origin)
    // Of what was stored when it was opened, the others are told only what they lack
    if (origin === DocStorage && this.isOpening) return
    this.edits.push({ update, origin })
    this.tick.due()
  }

  private flush(): void {
    if (this.isOpening || this.hasEnded) return
    const { edits } = this
    this.edits = []
    const { changed, untold } = this.carets.takeChanges()
    this.tellPages(edits, changed)
    this.tellServers(edits, untold)
    if (edits.some(({ origin }) => origin !== DocStorage)) this.storage?.changed()
  }

  private tellPages(edits: Edit[], carets: Caret[]): void {
    const senders = new Set(edits.map(({ origin }) => origin))
    let everyEdit: Uint8Array | undefined
    for (const page of this.pages) {
      if (senders.has(page)) {
        if (senders.size > 1) void page.sendEdit(messageOf(edits.filter(({ origin }) => origin !== page)))
      } else if (edits.length > 0) {
        everyEdit ??= messageOf(edits)
        void page.sendEdit(everyEdit)
      }
      if (carets.length > 0) page.carets?.send(this.carets.forPage(page, carets))
    }
  }

  private tellServers(edits: Edit[], carets: Caret[]): void {
    const news = edits.filter(({ origin }) => origin !== Servers)
    if (news.length === 0 && carets.length === 0) return
    const [first, ...rest] = updatesWithin(this.servers.maxEditBytes, news)
    this.servers.publish(first, carets)
    for (const update of rest) this.servers.publish(update, [])
  }

  /** Keeps the page in step with the doc and returns the largest edit the servers can share. */
  connect({ channel, page: id, held }: PageConnection, permissions: DocPermissions): number {
    const page = new ConnectedPage(this.receivedEdits, channel, permissions, {
      onCaret: (caret) => {
        const [me, , state] = caret
        if (state === null || this.servers.allowsCaret(id, me)) this.carets.setAt(page, caret)
        this.tick.due()
      },
      onWatch: () => page.carets?.send(this.carets.forPage(page, this.carets.all)),
      metaOf: (me) => this.home.room.getParticipant(me)?.meta,
    })
    const hasJoined = this.join(held, page).catch((error) => {
      channel.abort(SERVER_FELL_BEHIND)
      handleCallbackBug(error)
      return false
    })
    page.listen(hasJoined)
    channel.onClose(async () => {
      if (!(await hasJoined)) return
      this.carets.pageLeft(page)
      this.tick.due()
      // The last edits of a page that closed may still wait for their rule
      await page.decided
      this.pages.delete(page)
      void this.endIfUnused()
    })
    return this.servers.maxEditBytes
  }

  /** When the app returns a doc it kept, the page gets its contents before this copy opens. */
  private async join(held: Doc, page: ConnectedPage): Promise<boolean> {
    let snapshot: Y.Snapshot | undefined
    if (this.isOpening) {
      snapshot = Y.snapshot(held)
      await this.opening
    }
    if (!this.include(held)) {
      void page.channel.close()
      return false
    }
    this.pages.add(page)
    if (snapshot && holdsMore(this.doc, snapshot)) void page.sendEdit(editMessage(missingIn(snapshot, this.doc)))
    return true
  }

  private get isSaver(): boolean {
    return !this.isOpening && (this.servers.isHost || this.isAlone)
  }

  /** Ends once no page has the doc open and its edits are in good hands. */
  private async endIfUnused(): Promise<void> {
    if (this.isOpening) return
    if (this.isLeaving) return void this.storage?.saveNow()
    this.isLeaving = true
    while (this.pages.size === 0 && !this.hasEnded) {
      this.flush()
      if (this.isInGoodHands) {
        if (this.storage && this.isSaver) this.settleEdits()
        this.end()
        await this.leave()
      } else {
        await this.handOver()
      }
    }
    this.isLeaving = false
  }

  private settleEdits(error?: Error): void {
    for (const held of this.heldDocs.held()) {
      const home = held[HOME]
      if (home.edits === 'included') home.edits = error
    }
  }

  /** Saved where this server saves, and with the other servers. */
  private get isInGoodHands(): boolean {
    if (this.isStoring) return false
    return !this.servers.isAhead
  }

  /** Whether a save is under way here, or still to come. */
  private get isStoring(): boolean {
    if (!this.storage) return false
    if (this.isSaver) return this.storage.isBusy
    return this.storage.isSaving
  }

  private async handOver(): Promise<void> {
    if (this.isStoring) return await this.storage?.saveNow()
    try {
      await this.servers.agree()
    } catch (error) {
      handleCallbackBug(error)
      await this.endAs('failed')
    }
  }

  /** On `closed`, only the host saves what isn't saved. Without the room, each server does on its own. */
  private async endAs(cause: PartEnd): Promise<void> {
    if (this.hasEnded) return
    this.flush()
    this.end()
    this.closePages(cause)
    if (cause === 'closed') await this.storage?.stop()
    else if (!this.isInGoodHands) await this.saveAlone()
    await this.leave()
  }

  /** The app deleted what it had stored. */
  private async closeForAll(): Promise<void> {
    void this.servers.close().catch(handleCallbackBug)
    await this.endAs('closed')
  }

  /** The one that hosted the doc begins, so the others find what it saved. */
  private async saveAlone(): Promise<void> {
    const wasHost = this.servers.isHost
    this.isAlone = true
    this.isOpening = false
    this.storage?.changed()
    if (wasHost) await this.storage?.saveNow()
    else await this.storage?.saved()
  }

  private end(): void {
    this.hasEnded = true
    clearTimeout(this.unusedTimer)
    this.copies.delete(keyOf(this.home))
    this.stopFollowing()
    this.tick.stop()
  }

  private async leave(): Promise<void> {
    await this.servers.leave().catch(handleCallbackBug)
  }

  /** The docs of the app's code close too: an edit made in one later would open the doc again. */
  private closePages(cause: PartEnd): void {
    if (cause === 'failed') {
      const error = messagesLostError()
      if (!this.isInGoodHands || (this.storage && !this.isSaver)) this.settleEdits(error)
      this.abortPages()
      this.heldDocs.close(error)
      return
    }
    for (const page of this.pages) void page.channel.close()
    this.heldDocs.close(null)
  }

  private abortPages(): void {
    for (const page of this.pages) page.channel.abort(SERVER_FELL_BEHIND)
  }
}

function messagesLostError(): NetworkError {
  return new NetworkError(
    'This server lost its connection to the broadcast backend. Recent edits may be lost. Open the doc again.',
    true,
  )
}

function messageOf(edits: Edit[]): Uint8Array {
  return editMessage(Y.mergeUpdates(edits.map(({ update }) => update)))
}

/** `edits` in as few updates as fit in messages of `maxBytes`. */
function updatesWithin(maxBytes: number, edits: Edit[]): Uint8Array[] {
  const groups: Uint8Array[][] = []
  let bytes = 0
  for (const { update } of edits) {
    const group = groups.at(-1)
    bytes += update.byteLength
    if (group && bytes <= maxBytes) {
      group.push(update)
      continue
    }
    groups.push([update])
    bytes = update.byteLength
  }
  return groups.map((updates) => Y.mergeUpdates(updates))
}

/** Per channel host: a Cloudflare session Durable Object has docs of its own. */
function copiesHere(): Map<string, ServerDoc> {
  return hostLocal(SERVER_DOCS, () => new Map<string, ServerDoc>())
}

function keyOf({ inc, name }: { inc: string; name: string }): string {
  return JSON.stringify([inc, name])
}
