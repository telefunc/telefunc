export { DocPage }
export type { Channel }

import { Abort } from 'telefunc'
import type { ServerReplacerContext } from 'telefunc'
import { handleCallbackBug, invokeChannelListener } from 'telefunc/__internal'
import { assertUsage, type DocPermissions, type Rule } from './allow.js'

type Channel = ReturnType<ServerReplacerContext['createChannel']>

/** A page that has a doc open, held to what `allow()` lets it do. */
class DocPage {
  private readonly permissions: DocPermissions
  private isRefused = false
  /** The messages that wait for the `read` rule. */
  private unsent: Uint8Array[] = []
  private isAskingToRead = false
  /** Resolves once the `edit` rule decided on every edit that arrived. */
  decided: Promise<void> = Promise.resolve()

  constructor(
    readonly channel: Channel,
    permissions: DocPermissions,
  ) {
    this.permissions = permissions
  }

  /** Calls `apply` with each edit the page may make, in the order they arrive. */
  onEdit(apply: (message: Uint8Array) => void): void {
    const { edit } = this.permissions
    if (!edit) return
    if (edit === true) {
      this.channel.listenBinary(apply)
      return
    }
    this.channel.listenBinary((message) => {
      const applied = this.decided.then(async () => {
        if (await this.isAllowed(edit)) apply(message)
      })
      this.decided = applied.catch(() => {})
      return applied
    })
  }

  send(message: Uint8Array): void {
    if (this.channel.isClosed) return
    const { read } = this.permissions
    if (read === true) {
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
      if (await this.isAllowed(read)) {
        for (const message of messages) void this.deliver(message)
      }
    }
    this.isAskingToRead = false
  }

  /** A page that can't be sent an edit would miss it for good, so it is told that the doc ended. One that closed the
   *  doc needs no more edits, and an abort would cut off its own last ones. */
  private async deliver(message: Uint8Array): Promise<void> {
    try {
      await this.channel.sendBinary(message)
    } catch {
      if (!this.channel.isClosed) this.channel.abort()
    }
  }

  /** Closes the doc on the page where `rule` refuses: it may hold edits that no one else has. */
  private async isAllowed(rule: Rule): Promise<boolean> {
    if (this.isRefused) return false
    try {
      const answer = await askWithoutContext(rule)
      assertUsage(typeof answer === 'boolean', 'a function should return true or false')
      if (answer) return !this.isRefused
      this.refuse()
    } catch (err) {
      if (err instanceof Abort) {
        this.refuse(err.abortValue)
      } else {
        handleCallbackBug(err)
        this.refuse()
      }
    }
    return false
  }

  /** Closes the doc on the page. A value that JSON can't hold is reported, and the doc closes without it. */
  private refuse(abortValue?: unknown): void {
    this.isRefused = true
    try {
      this.channel.abort(abortValue)
    } catch (err) {
      handleCallbackBug(err)
    }
  }
}

/** An edit of one user makes the rules of the others run, which must not see that user's `getContext()`. */
function askWithoutContext(rule: Rule): Promise<boolean> {
  return new Promise((resolve, reject) => {
    invokeChannelListener(async () => resolve(await rule()), [], reject)
  })
}
