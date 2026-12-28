export { PageEdits }

import type { ClientReviverContext } from 'telefunc/client'
import { createDecoder } from 'lib0/decoding'
import * as Y from 'yjs'
import { SERVER_FELL_BEHIND, type Edits } from './contracts.js'
import type { Doc } from './Doc.js'
import { readMessage, readRefusal, takenBackMessage, updateMessage } from './syncMessages.js'
import { blankUpdate, holdsMore, isOfTakenBack, onlyOnPage, skipTakenBack, takeBack, type Ranges } from './takeBack.js'

type Channel = Pick<
  ReturnType<ClientReviverContext['createChannel']>,
  'isClosed' | 'isConnected' | 'sendBinary' | 'abort' | '_assertFits' | '_maxMessageBytes'
>

/** What the server may lack once the page is back: the doc as of the first edit without a connection, and each later one. */
type Offline = { doc: Uint8Array; edits: Uint8Array[] }

/** Sends the page's edits of `doc`, and takes back those that fail: too large to send, or refused by the server. */
class PageEdits {
  /** The edits that weren't sent, until they are taken back at the end of the current turn. */
  private unsent: Y.Transaction[] = []
  private error: unknown
  private offline: Offline | null = null
  /** How much of what this page inserted was sent, or waits in `offline`. */
  private sentClock = 0
  private isTakingBack = false

  constructor(
    readonly doc: Doc,
    public channel: Channel,
    public edits: Edits,
  ) {
    // A take-back needs what is deleted, except for what the same edit had inserted
    doc.on('afterTransaction', ({ origin, beforeState }: Y.Transaction) => {
      doc.gcFilter = ({ id }) => origin !== this.channel && id.clock >= (beforeState.get(id.client) ?? 0)
    })
    skipTakenBack(doc)
    doc.on('update', (update, origin, _doc, edit) => {
      if (origin === this.channel) {
        this.forgetDeleted(edit)
        return
      }
      // `takeBack()` also takes back what an app or an editor changes in answer to it, or the two would never end
      if (!this.isTakingBack) this.onEdit(update, edit)
    })
  }

  /** Goes on over another channel, to a server whose doc holds `update`, and sends what that doc lacks. */
  reconnect(channel: Channel, edits: Edits, update: Uint8Array): void {
    this.takeBackUnsent()
    const couldEdit = this.edits !== 'refused'
    this.channel = channel
    this.edits = edits
    const server = snapshotOf(update)
    const isMissing = holdsMore(this.doc, server)
    if (isMissing && edits !== 'refused') {
      this.sendMissing(server)
      return
    }
    this.offline = null
    this.returnTo(server)
    // Else a server that restarted with an older copy lacks what others wrote
    if (isMissing && couldEdit) this.doc._fail(refusedError())
  }

  receive(message: Uint8Array): void {
    // Else a piece that this message deletes too would come back
    this.takeBackUnsent()
    const accepted = readRefusal(message)
    if (!accepted) {
      readMessage(this.doc, createDecoder(message), { origin: this.channel })
      return
    }
    this.returnTo(accepted)
    if (!this.channel.isClosed) void this.channel.sendBinary(takenBackMessage())
    this.doc._fail(refusedError())
  }

  private onEdit(update: Uint8Array, edit: Y.Transaction): void {
    if (this.edits !== 'refused' && this.unsent.length === 0) {
      try {
        this.send(update, edit)
        return
      } catch (error) {
        this.error = error
      }
    }
    this.unsent.push(edit)
    // An editor misses what changes in the doc while it applies its own edit
    queueMicrotask(() => this.takeBackUnsent())
  }

  private send(update: Uint8Array, edit: Y.Transaction): void {
    if (isOfTakenBack(edit)) throw new Error('[@telefunc/yjs] An edit of what was undone before was undone too')
    const { store, clientID } = this.doc
    const blank = blankUpdate(clientID, this.sentClock, edit.beforeState.get(clientID) ?? 0)
    if (blank) update = Y.mergeUpdates([blank, update])
    const message = updateMessage(update)
    this.channel._assertFits(message)
    if (this.channel.isConnected) this.offline = null
    else this.keepOffline(update)
    if (!this.channel.isClosed) void this.channel.sendBinary(message)
    this.sentClock = Y.getState(store, clientID)
    this.forgetDeleted(edit)
  }

  private keepOffline(update: Uint8Array): void {
    if (this.offline) this.offline.edits.push(update)
    else this.offline = { doc: Y.encodeStateAsUpdate(this.doc), edits: [] }
  }

  private sendMissing(server: Y.Snapshot): void {
    const { doc, channel } = this
    if (!this.offline) {
      this.offline = { doc: Y.encodeStateAsUpdate(doc), edits: [] }
      this.sentClock = Y.getState(doc.store, doc.clientID)
    }
    const missing = [Y.diffUpdate(this.offline.doc, Y.encodeStateVector(server.sv)), ...this.offline.edits]
    try {
      const together = updateMessage(Y.mergeUpdates(missing))
      let messages = [together]
      if (together.byteLength > channel._maxMessageBytes) messages = missing.map((update) => updateMessage(update))
      for (const message of messages) void channel.sendBinary(message)
      this.offline = null
    } catch (error) {
      // Each edit had passed by itself, so nothing is undone
      channel.abort(SERVER_FELL_BEHIND)
      doc._fail(error)
    }
  }

  private takeBackUnsent(): void {
    const { unsent, error } = this
    const [first] = unsent
    if (!first) return
    this.unsent = []
    this.error = undefined
    this.takeBack(first.beforeState, Y.mergeDeleteSets(unsent.map(({ deleteSet }) => deleteSet)))
    if (error) this.doc._fail(error)
  }

  /** Takes back all that the server's doc doesn't hold. */
  private returnTo({ sv, ds }: Y.Snapshot): void {
    this.sentClock = sv.get(this.doc.clientID) ?? 0
    this.takeBack(sv, onlyOnPage(this.doc, ds))
  }

  private takeBack(before: Map<number, number>, deletions: Ranges): void {
    this.isTakingBack = true
    try {
      takeBack(this.doc, { before, deletions, origin: this.channel })
    } finally {
      this.isTakingBack = false
    }
  }

  /** Not where an edit may still be refused: the page's own value of a map's key deletes the one of others. */
  private forgetDeleted({ deleteSet }: Y.Transaction): void {
    const { doc, channel, edits } = this
    if (doc.gc && channel.isConnected && edits !== 'asked') Y.tryGc(deleteSet, doc.store, () => true)
  }
}

function snapshotOf(update: Uint8Array): Y.Snapshot {
  const doc = new Y.Doc()
  Y.applyUpdate(doc, update)
  return Y.snapshot(doc)
}

function refusedError(): Error {
  return new Error('[@telefunc/yjs] The server refused an edit, which was undone: see Doc.allow()')
}
