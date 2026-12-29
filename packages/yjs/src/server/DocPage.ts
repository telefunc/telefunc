export { DocPage }

import type { ParticipantMeta } from '@telefunc/room'
import { Abort } from 'telefunc'
import type { ServerReplacerContext } from 'telefunc'
import { handleCallbackBug } from 'telefunc/__internal'
import * as Y from 'yjs'
import type { Caret, NamedCaret } from '../carets/carets.js'
import { SERVER_FELL_BEHIND } from '../shared/contracts.js'
import { assertUsage, type DocPermissions, type Rule } from '../shared/permissions.js'
import { Servers } from './Servers.js'
import { caretsMessage, isTakenBack, isWatch, readCarets, readMessage, refusalMessage } from '../shared/syncMessages.js'
import { withoutContext } from './withoutContext.js'

type Channel = Pick<
  ReturnType<ServerReplacerContext['createChannel']>,
  'isClosed' | 'sendBinary' | 'listenBinary' | 'close' | 'abort'
>

type Owner = {
  onCaret: (caret: Caret) => void
  /** The page shows the carets of others from now on. */
  onWatch: () => void
  /** The `meta` of a participant, whom this server may not know yet. */
  metaOf: (me: string) => ParticipantMeta | undefined
}

/** A page that has a doc open, held to what `Doc.allow()` lets it do. */
class DocPage {
  /** Set from a refused edit until the page took it back: what it sent meanwhile builds on that edit. */
  private isTakingBack = false
  /** The messages that wait for the `read` rule. */
  private unsent: Uint8Array[] = []
  private isAskingToRead = false
  private isWatching = false
  /** The carets that wait for the page to take the ones before. */
  private unsentCarets = new Map<string, Caret>()
  private isSendingCarets = false
  /** What the page was told last of each participant. */
  private readonly toldCarets = new Map<string, { caret: Caret; meta: ParticipantMeta }>()
  /** Resolves once the `edit` rule decided on every edit that arrived. */
  decided: Promise<void> = Promise.resolve()

  constructor(
    private readonly doc: Y.Doc,
    readonly channel: Channel,
    private readonly permissions: DocPermissions,
    private readonly owner: Owner,
  ) {}

  /** Applies the edits the page may make, in the order they arrive. */
  listen(): void {
    this.channel.listenBinary((message) => {
      if (this.takeCarets(message)) return
      const { edit } = this.permissions
      if (!edit) return
      if (edit === true) return this.apply(message)
      const applied = this.decided.then(() => this.applyAllowed(message, edit))
      this.decided = applied.catch(() => {})
      return applied
    })
  }

  /** Whether the message is about carets. */
  private takeCarets(message: Uint8Array): boolean {
    if (isWatch(message)) {
      this.isWatching = true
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
      readMessage(this.doc, message, { origin: this })
    } finally {
      takeWaiting(this.doc)
      for (const edit of ofOtherServers) Y.applyUpdateV2(this.doc, edit, Servers)
    }
  }

  /** One message at a time: a caret that moves meanwhile is sent once, where it is then. */
  sendCarets(carets: Caret[]): void {
    if (!this.isWatching) return
    for (const caret of carets) if (this.isNews(caret)) this.unsentCarets.set(caret[0], caret)
    if (this.unsentCarets.size > 0 && !this.isSendingCarets) void this.sendUnsentCarets()
  }

  private isNews(caret: Caret): boolean {
    const [me, , state] = caret
    if (state === null) return true
    const meta = this.owner.metaOf(me)
    // Told once their name is known
    if (!meta) return false
    const told = this.toldCarets.get(me)
    return told?.caret !== caret || told.meta !== meta
  }

  private async sendUnsentCarets(): Promise<void> {
    this.isSendingCarets = true
    while (this.unsentCarets.size > 0 && !this.channel.isClosed && (await this.mayRead())) {
      const carets = [...this.unsentCarets.values()].map((caret) => this.named(caret))
      this.unsentCarets.clear()
      await this.deliver(caretsMessage(carets))
    }
    this.isSendingCarets = false
  }

  private named(caret: Caret): NamedCaret {
    const [me, clientID, state] = caret
    const meta = this.owner.metaOf(me)
    const told = this.toldCarets.get(me)
    if (state === null || !meta) {
      this.toldCarets.delete(me)
      return [me, clientID, null]
    }
    this.toldCarets.set(me, { caret, meta })
    if (told?.meta === meta) return caret
    return [...caret, meta]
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
    while (this.unsent.length > 0 && !this.channel.isClosed) {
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

/** A rule that throws allows nothing. */
async function askRule(rule: Rule): Promise<{ isAllowed: boolean; abortValue?: unknown }> {
  try {
    const isAllowed = await withoutContext(rule)
    assertUsage(typeof isAllowed === 'boolean', 'A function of Doc.allow() should return true or false')
    return { isAllowed }
  } catch (err) {
    if (err instanceof Abort) return { isAllowed: false, abortValue: err.abortValue }
    handleCallbackBug(err)
    return { isAllowed: false }
  }
}
