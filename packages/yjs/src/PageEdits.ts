export { PageEdits }

import type { ClientReviverContext } from 'telefunc/client'
import { createDecoder } from 'lib0/decoding'
import * as Y from 'yjs'
import type { Edits } from './contracts.js'
import type { Doc } from './Doc.js'
import { readMessage, readRefusal, takenBackMessage, updateMessage } from './syncMessages.js'
import { blankUpdate, onlyOnPage, skipTakenBack, takeBack, type Ranges } from './takeBack.js'

type Channel = Pick<ReturnType<ClientReviverContext['createChannel']>, 'isClosed' | 'sendBinary'>

/** Sends the page's edits of `doc`, and takes back those that fail: too large to send, or refused by the server. */
class PageEdits {
  /** The edits that weren't sent, until they are taken back at the end of the current turn. */
  private unsent: Y.Transaction[] = []
  private error: unknown
  /** How much of what this page inserted was sent. */
  private sentClock = 0
  private isTakingBack = false

  constructor(
    private readonly doc: Doc,
    private readonly channel: Channel,
    private readonly edits: Edits,
  ) {
    this.keepDeleted()
    skipTakenBack(doc)
    doc.on('update', (update, origin, _doc, edit) => {
      // `takeBack()` also takes back what an app or an editor changes in answer to it, or the two would never end
      if (origin === channel || channel.isClosed || this.isTakingBack) return
      this.onEdit(update, edit)
    })
  }

  receive(message: Uint8Array): void {
    // Else a piece that this message deletes too would come back
    this.takeBackUnsent()
    const accepted = readRefusal(message)
    if (!accepted) {
      readMessage(this.doc, createDecoder(message), { origin: this.channel })
      return
    }
    this.sentClock = accepted.sv.get(this.doc.clientID) ?? 0
    this.takeBack(onlyOnPage(this.doc, accepted.ds))
    void this.channel.sendBinary(takenBackMessage())
    this.doc._fail(new Error('[@telefunc/yjs] The server refused an edit, which was undone: see Doc.allow()'))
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
    const { store, clientID } = this.doc
    const blank = blankUpdate(clientID, this.sentClock, edit.beforeState.get(clientID) ?? 0)
    if (blank) update = Y.mergeUpdates([blank, update])
    void this.channel.sendBinary(updateMessage(update))
    this.sentClock = Y.getState(store, clientID)
    if (this.edits === 'applied') Y.tryGc(edit.deleteSet, store, () => true)
  }

  private takeBackUnsent(): void {
    const { unsent, error } = this
    if (unsent.length === 0) return
    this.unsent = []
    this.error = undefined
    this.takeBack(Y.mergeDeleteSets(unsent.map(({ deleteSet }) => deleteSet)))
    if (error) this.doc._fail(error)
  }

  private takeBack(deletions: Ranges): void {
    this.isTakingBack = true
    try {
      takeBack(this.doc, { insertedFrom: this.sentClock, deletions, origin: this.channel })
    } finally {
      this.isTakingBack = false
    }
  }

  /** Yjs throws away what is deleted, which a take-back needs. */
  private keepDeleted(): void {
    const { doc, channel, edits } = this
    if (edits === 'asked') {
      // Also what others delete: the page's own refused value of a map's key deletes theirs
      doc.gc = false
      return
    }
    let isOwn = false
    doc.on('afterTransaction', ({ origin }) => {
      isOwn = origin !== channel
    })
    doc.gcFilter = () => !isOwn
  }
}
