export { ConnectedPage }
export type { ServerChannel }

import type { ParticipantMeta } from '@telefunc/room'
import { Abort } from 'telefunc'
import type { ServerReplacerContext } from 'telefunc'
import { handleCallbackBug } from 'telefunc/__internal'
import * as Y from 'yjs'
import { CaretFeed } from '../carets/CaretFeed.js'
import type { Caret } from '../carets/carets.js'
import { SERVER_FELL_BEHIND } from '../shared/contracts.js'
import { applyEdit, isTakenBack, isWatch, readCarets, refusalMessage } from '../shared/pageMessages.js'
import { askRule, type DocPermissions, type Rule } from './permissions.js'
import { Servers } from './Servers.js'

type ServerChannel = ReturnType<ServerReplacerContext['createChannel']>

type Owner = {
  onCaret: (caret: Caret) => void
  /** The page shows the carets of others from now on. */
  onWatch: () => void
  /** The `meta` of a participant, whom this server may not know yet. */
  metaOf: (me: string) => ParticipantMeta | undefined
}

/** A page that has a doc open, held to what `Doc.allow()` lets it do. */
class ConnectedPage {
  /** Set from a refused edit until the page took it back: what it sent meanwhile builds on that edit. */
  private isTakingBack = false
  /** The messages that wait for the `read` rule. */
  private unsent: Uint8Array[] = []
  private isAskingToRead = false
  /** Resolves once the `edit` rule decided on every edit that arrived. */
  decided: Promise<void> = Promise.resolve()
  /** The carets of others, for the page. */
  readonly carets: CaretFeed

  constructor(
    private readonly doc: Y.Doc,
    readonly channel: Pick<ServerChannel, 'isClosed' | 'sendBinary' | 'listenBinary' | 'close' | 'abort'>,
    private readonly permissions: DocPermissions,
    private readonly owner: Owner,
  ) {
    this.carets = new CaretFeed({
      mayRead: () => this.mayRead(),
      send: (message) => this.deliver(message),
      metaOf: owner.metaOf,
    })
  }

  /** Listens at once. Edits wait in order until the page can join this copy of the doc. */
  listen(ready?: Promise<boolean>): void {
    const receive = (message: Uint8Array) => {
      if (this.takeCarets(message)) return
      const { edit } = this.permissions
      if (!edit) return
      if (edit === true) return this.apply(message)
      const applied = this.decided.then(() => this.applyAllowed(message, edit))
      this.decided = applied.catch(() => {})
      return applied
    }
    if (!ready) return void this.channel.listenBinary(receive)
    this.channel.listenBinary(async (message) => {
      if (await ready) return receive(message)
    })
  }

  /** Whether the message is about carets. */
  private takeCarets(message: Uint8Array): boolean {
    if (isWatch(message)) {
      this.carets.start()
      this.owner.onWatch()
      return true
    }
    const carets = readCarets(message)
    if (!carets) return false
    for (const caret of carets) this.owner.onCaret(caret)
    return true
  }

  private async applyAllowed(message: Uint8Array, edit: Rule): Promise<void> {
    if (isTakenBack(message)) {
      this.isTakingBack = false
      return
    }
    if (this.isTakingBack) return
    const { isAllowed } = await askRule(edit)
    if (isAllowed) {
      this.apply(message)
      return
    }
    this.isTakingBack = true
    this.sendEdit(refusalMessage(this.doc))
  }

  /** An edit that builds on one the doc lacks is dropped: no event tells of it, and everyone would load it. */
  private apply(message: Uint8Array): void {
    const ofOtherServers = takeWaiting(this.doc)
    try {
      applyEdit(this.doc, message, { origin: this })
    } finally {
      takeWaiting(this.doc)
      for (const edit of ofOtherServers) Y.applyUpdateV2(this.doc, edit, Servers)
    }
  }

  sendEdit(message: Uint8Array): void {
    if (this.channel.isClosed) return
    const { read } = this.permissions
    if (!read) {
      void this.deliver(message)
      return
    }
    this.unsent.push(message)
    if (!this.isAskingToRead) void this.sendAllowed()
  }

  private async sendAllowed(): Promise<void> {
    this.isAskingToRead = true
    while (this.unsent.length > 0) {
      // What arrives while the rule runs waits for its next run
      const messages = this.unsent
      this.unsent = []
      if (!(await this.mayRead())) break
      for (const message of messages) void this.deliver(message)
    }
    this.isAskingToRead = false
  }

  /** The doc closes on a page that may read it no longer. */
  private async mayRead(): Promise<boolean> {
    if (this.channel.isClosed) return false
    const { read } = this.permissions
    if (!read) return true
    const { isAllowed, abortValue } = await askRule(read)
    if (!isAllowed) this.endAccess(abortValue)
    return isAllowed
  }

  private endAccess(abortValue: unknown): void {
    try {
      this.channel.abort(abortValue)
    } catch (err) {
      // It ended, without the value: that one isn't serializable
      handleCallbackBug(err)
    }
  }

  /** A page that can't be sent an edit would miss it for good, so its connection ends. One that closed the doc needs no
   *  more edits, and an abort would cut off its own last ones. */
  private async deliver(message: Uint8Array): Promise<void> {
    try {
      await this.channel.sendBinary(message)
    } catch {
      if (!this.channel.isClosed) this.channel.abort(SERVER_FELL_BEHIND)
    }
  }
}

/** Removes and returns the edits that Yjs holds back because one they build on hasn't arrived. */
function takeWaiting({ store }: Y.Doc): Uint8Array[] {
  const { pendingStructs, pendingDs } = store
  store.pendingStructs = null
  store.pendingDs = null
  return [pendingStructs?.update, pendingDs].filter((edit) => edit != null)
}
