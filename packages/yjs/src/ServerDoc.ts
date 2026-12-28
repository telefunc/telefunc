export { ServerDoc }

import { Broadcast } from 'telefunc'
import type { ServerReplacerContext } from 'telefunc'
import { handleCallbackBug, hostLocal, markHandled, Tick, unrefTimer } from 'telefunc/__internal'
import * as Y from 'yjs'
import { STORE, type AppStore, type StoredDoc } from './AppStore.js'
import { SERVER_FELL_BEHIND } from './contracts.js'
import type { DocPermissions } from './permissions.js'
import { DocPage } from './DocPage.js'
import { DocStorage } from './DocStorage.js'
import { OtherServers } from './OtherServers.js'
import { updateMessage } from './syncMessages.js'

type Channel = ReturnType<ServerReplacerContext['createChannel']>
/** An edit, and where it came from: the page, `Broadcast` or `OtherServers`, `DocStorage`, or the app's own code. */
type Edit = { update: Uint8Array; origin: unknown }

const SERVER_DOCS = Symbol.for('telefunc.yjs.serverDocs')
/** How long a doc of `Doc.open()` waits for a telefunction to return it. */
const UNUSED_MS = 10_000

/** A server's one doc of a `guid`, while a page here has it open or an edit isn't saved: the first one a telefunction
 *  returned or opened. It sends its edits to the pages and to the other servers, once per tick. */
class ServerDoc {
  private readonly pages = new Set<DocPage>()
  private edits: Edit[] = []
  private readonly tick = new Tick(() => this.flush())
  private readonly otherServers: OtherServers
  /** The other docs of the `guid` that telefunctions returned or opened. */
  private readonly followers = new WeakSet<Y.Doc>()
  /** Of a doc of `Doc.open()`: settles once the doc holds what is stored of it. */
  opening: Promise<void> | null = null
  private storage: DocStorage | null = null
  /** Whether `Doc.close()` ended it. */
  isClosed = false

  /** The server's doc of the `guid` of `returned`, with what `returned` holds. */
  static of(returned: StoredDoc): ServerDoc {
    // Per channel host: a Cloudflare session Durable Object has docs of its own
    const serverDocs = hostLocal(SERVER_DOCS, () => new Map<string, ServerDoc>())
    let serverDoc = serverDocs.get(returned.guid)
    if (!serverDoc) {
      serverDoc = new ServerDoc(returned, serverDocs)
      serverDocs.set(returned.guid, serverDoc)
    }
    serverDoc.include(returned)
    return serverDoc
  }

  private constructor(
    readonly doc: Y.Doc,
    private readonly serverDocs: Map<string, ServerDoc>,
  ) {
    doc.on('update', this.onUpdate)
    this.otherServers = new OtherServers(doc, {
      onUnreachable: () => this.abortPages(),
      onClosed: () => this.close(),
    })
  }

  private abortPages(): void {
    for (const page of this.pages) page.channel.abort(SERVER_FELL_BEHIND)
  }

  private include(returned: StoredDoc): void {
    if (returned !== this.doc && !this.followers.has(returned)) this.follow(returned)
    const store = returned[STORE]
    if (store) this.opening ??= markHandled(this.open(store))
  }

  private async open(store: AppStore): Promise<void> {
    try {
      this.storage = await DocStorage.open(this.doc, store, {
        onClosed: () => this.close(),
        onSaved: () => this.endIfUnused(),
      })
    } catch (error) {
      this.abortPages()
      this.end()
      throw error
    }
    if (!this.storage) this.close()
    else if (this.isClosed) await this.storage.leave()
    else unrefTimer(setTimeout(() => this.endIfUnused(), UNUSED_MS))
  }

  private readonly onUpdate = (update: Uint8Array, origin: unknown) => {
    this.edits.push({ update, origin })
    this.tick.due()
  }

  private flush(): void {
    const { edits } = this
    if (edits.length === 0) return
    this.edits = []
    const senders = new Set(edits.map(({ origin }) => origin))
    const everyEdit = mergedMessage(edits)
    for (const page of this.pages) {
      if (!senders.has(page)) page.send(everyEdit)
      else if (senders.size > 1) page.send(mergedMessage(edits.filter(({ origin }) => origin !== page)))
    }
    const local = edits.filter(({ origin }) => origin !== Broadcast && origin !== OtherServers)
    if (local.length > 0) this.otherServers.publish(mergedMessage(local), { isKept: this.storage !== null })
    if (this.storage) this.keep(edits, this.storage)
  }

  /** An edit of `Broadcast` was kept by its own server. One of `OtherServers` may not have been, or the last save may
   *  lack it. */
  private keep(edits: Edit[], storage: DocStorage): void {
    const unkept = edits.filter(({ origin }) => origin !== Broadcast && origin !== DocStorage)
    if (unkept.length > 0) storage.keep(merged(unkept))
    if (edits.some(({ origin }) => origin === Broadcast)) storage.saveSoon()
  }

  /** Keeps another returned doc of the `guid` live, for as long as the app holds it. */
  private follow(returned: Y.Doc): void {
    this.followers.add(returned)
    forward(returned, this.doc)
    forwardWeakly(this.doc, new WeakRef(returned))
  }

  /** Keeps the page at `channel` in step, as far as `permissions` let it. */
  connect(channel: Channel, permissions: DocPermissions): void {
    const page = new DocPage(this.doc, channel, permissions)
    this.pages.add(page)
    page.listen()
    channel.onClose(async () => {
      // The last edits of a page that closed may still wait for their rule
      await page.decided
      this.pages.delete(page)
      this.endIfUnused()
    })
  }

  /** Ends once no page has the doc open and it is saved. */
  private endIfUnused(): void {
    if (this.pages.size > 0 || (this.opening && !this.storage)) return
    this.flush()
    if (this.storage?.isSaving) this.storage.saveNow()
    else this.end()
  }

  /** `Doc.close()` was called: the doc closes on every page, and nothing is saved any longer. */
  private close(): void {
    this.isClosed = true
    for (const page of this.pages) void page.channel.close()
    this.end()
  }

  private end(): void {
    if (this.serverDocs.get(this.doc.guid) !== this) return
    this.serverDocs.delete(this.doc.guid)
    this.flush()
    this.tick.stop()
    this.doc.off('update', this.onUpdate)
    this.otherServers.leave()
    if (!this.opening) return
    // Where it fails, the store drops the doc's life later
    if (this.storage) void markHandled(this.storage.leave())
    if (!this.isClosed) this.doc.once('update', () => this.openAgain())
  }

  /** The app's code still held the doc, and edited it. */
  private openAgain(): void {
    ServerDoc.of(this.doc).opening?.catch(handleCallbackBug)
  }
}

function forward(from: Y.Doc, to: Y.Doc): void {
  Y.applyUpdate(to, Y.encodeStateAsUpdate(from), from)
  from.on('update', (update: Uint8Array, origin: unknown) => {
    if (origin !== to) Y.applyUpdate(to, update, from)
  })
}

/** As `forward()`, until `to` is collected. Nothing here may close over the doc `to` refers to. */
function forwardWeakly(from: Y.Doc, to: WeakRef<Y.Doc>): void {
  const apply = (update: Uint8Array, origin?: unknown) => {
    const doc = to.deref()
    if (!doc) from.off('update', apply)
    else if (origin !== doc) Y.applyUpdate(doc, update, from)
  }
  apply(Y.encodeStateAsUpdate(from))
  from.on('update', apply)
}

function mergedMessage(edits: Edit[]): Uint8Array {
  return updateMessage(merged(edits))
}

function merged(edits: Edit[]): Uint8Array {
  return Y.mergeUpdates(edits.map(({ update }) => update))
}
