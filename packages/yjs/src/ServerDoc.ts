export { ServerDoc }

import { Broadcast } from 'telefunc'
import type { ServerReplacerContext } from 'telefunc'
import { hostLocal, Tick } from 'telefunc/__internal'
import * as Y from 'yjs'
import { SERVER_FELL_BEHIND } from './contracts.js'
import type { DocPermissions } from './permissions.js'
import { DocPage } from './DocPage.js'
import { OtherServers } from './OtherServers.js'
import { updateMessage } from './syncMessages.js'

type Channel = ReturnType<ServerReplacerContext['createChannel']>
/** An edit, and where it came from: the page, `Broadcast`, or the app's own code. */
type Edit = { update: Uint8Array; origin: unknown }

const SERVER_DOCS = Symbol.for('telefunc.yjs.serverDocs')

/** A server's one doc of a `guid`, while a page here has it open: the first one a telefunction returned. It sends its
 *  edits to the pages and to the other servers, once per tick. */
class ServerDoc {
  private readonly pages = new Set<DocPage>()
  private edits: Edit[] = []
  private readonly tick = new Tick(() => this.flush())
  private readonly otherServers: OtherServers

  /** The server's doc of the `guid` of `returned`, with what `returned` holds. */
  static of(returned: Y.Doc): ServerDoc {
    // Per channel host: a Cloudflare session Durable Object has docs of its own
    const serverDocs = hostLocal(SERVER_DOCS, () => new Map<string, ServerDoc>())
    const held = serverDocs.get(returned.guid)
    if (held) {
      if (held.doc !== returned) held.follow(returned)
      return held
    }
    const serverDoc = new ServerDoc(returned, serverDocs)
    serverDocs.set(returned.guid, serverDoc)
    return serverDoc
  }

  private constructor(
    readonly doc: Y.Doc,
    private readonly serverDocs: Map<string, ServerDoc>,
  ) {
    doc.on('update', this.onUpdate)
    this.otherServers = new OtherServers(doc, {
      onUnreachable: () => {
        for (const page of this.pages) page.channel.abort(SERVER_FELL_BEHIND)
      },
    })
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
    const local = edits.filter(({ origin }) => origin !== Broadcast)
    if (local.length > 0) this.otherServers.publish(mergedMessage(local))
  }

  /** Keeps another returned doc of the `guid` live, for as long as the app holds it. */
  private follow(returned: Y.Doc): void {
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
      if (this.pages.size === 0) this.end()
    })
  }

  private end(): void {
    this.serverDocs.delete(this.doc.guid)
    this.flush()
    this.tick.stop()
    this.doc.off('update', this.onUpdate)
    this.otherServers.leave()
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
  return updateMessage(Y.mergeUpdates(edits.map(({ update }) => update)))
}
