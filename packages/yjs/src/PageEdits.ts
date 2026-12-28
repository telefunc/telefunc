export { PageEdits }

import type { ClientReviverContext } from 'telefunc/client'
import { createDecoder } from 'lib0/decoding'
import * as Y from 'yjs'
import type { Edits } from './contracts.js'
import type { Doc } from './Doc.js'
import { readMessage, readRefusal, takenBackMessage, updateMessage } from './syncMessages.js'
import { blankUpdate, holdsMore, isOfTakenBack, onlyOnPage, skipTakenBack, takeBack, type Ranges } from './takeBack.js'

type Channel = Pick<
  ReturnType<ClientReviverContext['createChannel']>,
  'isClosed' | 'isConnected' | 'sendBinary' | '_assertFits'
>

/** Sends the page's edits of `doc`, and takes back those that fail: too large to send, or refused by the server. */
class PageEdits {
  /** The edits that weren't sent, until they are taken back at the end of the current turn. */
  private unsent: Y.Transaction[] = []
  private error: unknown
  /** How much of what this page inserted was sent. */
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

  /** Goes on over another channel, to a server whose doc holds `update`. What that doc lacks is one edit. False where it
   *  is too large to send: the page's doc stays as it is, and can reconnect later. */
  reconnect(channel: Channel, edits: Edits, update: Uint8Array): boolean {
    this.takeBackUnsent()
    const { doc } = this
    const couldEdit = this.edits !== 'refused'
    this.channel = channel
    this.edits = edits
    const server = snapshotOf(update)
    this.sentClock = server.sv.get(doc.clientID) ?? 0
    if (!holdsMore(doc, server)) return true
    if (edits === 'refused') {
      this.returnTo(server)
      // Else a server that restarted with an older copy lacks what others wrote
      if (couldEdit) doc._fail(refusedError())
      return true
    }
    try {
      void channel.sendBinary(updateMessage(Y.encodeStateAsUpdate(doc, Y.encodeStateVector(server.sv))))
    } catch (error) {
      console.error(error)
      return false
    }
    this.sentClock = Y.getState(doc.store, doc.clientID)
    return true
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
    // Without a connection, `reconnect()` sends it
    if (this.channel.isClosed) {
      this.channel._assertFits(updateMessage(update))
      return
    }
    const { store, clientID } = this.doc
    const blank = blankUpdate(clientID, this.sentClock, edit.beforeState.get(clientID) ?? 0)
    if (blank) update = Y.mergeUpdates([blank, update])
    void this.channel.sendBinary(updateMessage(update))
    this.sentClock = Y.getState(store, clientID)
    this.forgetDeleted(edit)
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
