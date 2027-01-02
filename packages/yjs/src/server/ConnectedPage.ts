export { ConnectedPage }
export type { ServerChannel }

import type { ParticipantMeta } from '@telefunc/room'
import type { ServerReplacerContext } from 'telefunc'
import { CaretFeed } from '../carets/CaretFeed.js'
import type { Caret } from '../carets/carets.js'
import { SERVER_FELL_BEHIND } from '../shared/contracts.js'
import { isTakenBack, isWatch, readCarets, refusalMessage } from '../shared/pageMessages.js'
import type { ReceivedEdits } from './ReceivedEdits.js'
import { askRule, type DocPermissions, type EditRule } from './permissions.js'

type ServerChannel = ReturnType<ServerReplacerContext['createChannel']>

type Owner = {
  onCaret: (caret: Caret) => void
  /** The page shows the carets of others from now on. */
  onWatch: () => void
  /** The `meta` of a participant, whom this server may not know yet. */
  metaOf: (me: string) => ParticipantMeta | undefined
}

/** What is checked together goes to everyone as one message, which has to fit any backend. */
const CHECKED_TOGETHER_MAX_BYTES = 1024 * 1024

/** A page that has a doc open, held to what `Doc.allow()` lets it do. */
class ConnectedPage {
  /** Set from a refused edit until the page took it back: what it sent meanwhile builds on that edit. */
  private isTakingBack = false
  /** The messages that wait for the next run of the `read` rule. */
  private unsent: Uint8Array[] = []
  private sending: Promise<void> = Promise.resolve()
  /** The messages that wait for the next run of the `edit` rule. */
  private undecided: Uint8Array[] = []
  private undecidedBytes = 0
  /** Resolves once the `edit` rule decided on every edit that arrived. */
  decided: Promise<void> = Promise.resolve()
  /** The carets of others, for the page. */
  carets?: CaretFeed

  constructor(
    private readonly edits: ReceivedEdits,
    readonly channel: Pick<
      ServerChannel,
      'isClosed' | 'sendBinary' | 'listenBinary' | 'close' | 'abort' | '_abortFromCallback'
    >,
    private readonly permissions: DocPermissions,
    private readonly owner: Owner,
  ) {}

  /** Takes what the page sends, in the order it arrives, once `hasJoined` tells that the page has this doc. */
  listen(hasJoined: Promise<boolean>): void {
    this.channel.listenBinary(async (message) => {
      if (await hasJoined) await this.receive(message)
    })
  }

  private receive(message: Uint8Array): Promise<void> | void {
    if (this.takeCarets(message)) return
    const { edit } = this.permissions
    if (!edit) return
    if (edit === true) return this.edits.apply(message, this)
    if (isTakenBack(message)) {
      this.undecided = []
      this.decided = this.decided.then(() => {
        this.isTakingBack = false
      })
      return this.decided
    }
    this.undecidedBytes += message.byteLength
    if (this.undecided.length > 0 && this.undecidedBytes <= CHECKED_TOGETHER_MAX_BYTES) {
      this.undecided.push(message)
      return this.decided
    }
    const messages = [message]
    this.undecided = messages
    this.undecidedBytes = message.byteLength
    const applied = this.decided.then(() => this.decide(messages, edit))
    this.decided = applied.catch(() => {})
    return applied
  }

  /** Whether the message is about carets. */
  private takeCarets(message: Uint8Array): boolean {
    if (isWatch(message)) {
      this.carets ??= new CaretFeed({
        mayRead: () => this.mayRead(),
        send: (message) => this.deliver(message),
        metaOf: this.owner.metaOf,
      })
      this.owner.onWatch()
      return true
    }
    const carets = readCarets(message)
    if (!carets) return false
    for (const caret of carets) this.owner.onCaret(caret)
    return true
  }

  private async decide(messages: Uint8Array[], edit: EditRule): Promise<void> {
    // The page may already have taken an edit back and started a new list
    if (this.undecided === messages) this.undecided = []
    if (this.isTakingBack) return
    const answer = await this.edits.applyIfAllowed(messages, this, edit)
    if (answer === true) return
    this.isTakingBack = true
    // First, as an Abort ends the connection that takes the undo to the page
    await this.sendEdit(refusalMessage(this.edits.doc))
    if (answer !== false) throw answer
  }

  /** Resolves once the message is on its way, or the page may read the doc no longer. */
  sendEdit(message: Uint8Array): Promise<void> | void {
    if (this.channel.isClosed) return
    const { read } = this.permissions
    if (!read) {
      void this.deliver(message)
      return
    }
    this.unsent.push(message)
    if (this.unsent.length === 1) this.sending = this.sending.then(() => this.sendAllowed())
    return this.sending
  }

  private async sendAllowed(): Promise<void> {
    const messages = this.unsent
    this.unsent = []
    if (!(await this.mayRead())) return
    for (const message of messages) void this.deliver(message)
  }

  /** The doc closes on a page that may read it no longer. */
  private async mayRead(): Promise<boolean> {
    if (this.channel.isClosed) return false
    const { read } = this.permissions
    if (!read) return true
    const answer = await askRule(read)
    if (answer === true) return true
    if (answer !== false) this.channel._abortFromCallback(answer)
    else if (!this.channel.isClosed) this.channel.abort()
    return false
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
