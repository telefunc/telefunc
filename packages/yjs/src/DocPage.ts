export { DocPage }

import { Abort } from 'telefunc'
import type { ServerReplacerContext } from 'telefunc'
import { handleCallbackBug } from 'telefunc/__internal'
import { createDecoder } from 'lib0/decoding'
import * as Y from 'yjs'
import { SERVER_FELL_BEHIND } from './contracts.js'
import { OtherServers } from './OtherServers.js'
import { assertUsage, type DocPermissions, type Rule } from './permissions.js'
import { isTakenBack, readMessage, refusalMessage } from './syncMessages.js'
import { withoutContext } from './withoutContext.js'

type Channel = Pick<
  ReturnType<ServerReplacerContext['createChannel']>,
  'isClosed' | 'sendBinary' | 'listenBinary' | 'close' | 'abort'
>

/** A page that has a doc open, held to what `Doc.allow()` lets it do. */
class DocPage {
  /** Set from a refused edit until the page took it back: what it sent meanwhile builds on that edit. */
  private isTakingBack = false
  /** The messages that wait for the `read` rule. */
  private unsent: Uint8Array[] = []
  private isAskingToRead = false
  /** Resolves once the `edit` rule decided on every edit that arrived. */
  decided: Promise<void> = Promise.resolve()

  constructor(
    private readonly doc: Y.Doc,
    readonly channel: Channel,
    private readonly permissions: DocPermissions,
  ) {}

  /** Applies the edits the page may make, in the order they arrive. */
  listen(): void {
    const { edit } = this.permissions
    if (!edit) return
    if (edit === true) {
      this.channel.listenBinary((message) => this.apply(message))
      return
    }
    this.channel.listenBinary((message) => {
      const applied = this.decided.then(() => this.applyAllowed(message, edit))
      this.decided = applied.catch(() => {})
      return applied
    })
  }

  private async applyAllowed(message: Uint8Array, edit: Rule): Promise<void> {
    if (isTakenBack(message)) {
      this.isTakingBack = false
      return
    }
    if (this.isTakingBack) return
    if (await isAllowed(edit)) {
      this.apply(message)
      return
    }
    this.isTakingBack = true
    this.send(refusalMessage(this.doc))
  }

  /** An edit that builds on one the doc lacks is dropped: no event tells of it, and everyone would load it. */
  private apply(message: Uint8Array): void {
    const ofOtherServers = takeWaiting(this.doc)
    try {
      readMessage(this.doc, createDecoder(message), { origin: this })
    } finally {
      takeWaiting(this.doc)
      for (const edit of ofOtherServers) Y.applyUpdateV2(this.doc, edit, OtherServers)
    }
  }

  send(message: Uint8Array): void {
    if (this.channel.isClosed) return
    const { read } = this.permissions
    if (!read) {
      void this.deliver(message)
      return
    }
    this.unsent.push(message)
    if (!this.isAskingToRead) void this.sendAllowed(read)
  }

  private async sendAllowed(read: Rule): Promise<void> {
    this.isAskingToRead = true
    while (this.unsent.length > 0 && !this.channel.isClosed) {
      // What arrives while the rule runs waits for its next run
      const messages = this.unsent
      this.unsent = []
      if (!(await isAllowed(read))) {
        this.channel.abort()
        break
      }
      for (const message of messages) void this.deliver(message)
    }
    this.isAskingToRead = false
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
async function isAllowed(rule: Rule): Promise<boolean> {
  try {
    const answer = await withoutContext(rule)
    assertUsage(typeof answer === 'boolean', 'A function of Doc.allow() should return true or false')
    return answer
  } catch (err) {
    if (!(err instanceof Abort)) handleCallbackBug(err)
    return false
  }
}
