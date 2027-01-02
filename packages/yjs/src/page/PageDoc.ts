export { PageDoc }

import { invokeChannelListener, Listeners } from 'telefunc/__internal'
import type { Awareness } from 'y-protocols/awareness'
import * as Y from 'yjs'
import { awarenessOf, type Me, watchingAwareness } from '../carets/awareness.js'
import { PageCarets } from '../carets/PageCarets.js'
import { whileHeld } from '../shared/whileHeld.js'
import type { PageChannel } from './PageEdits.js'

type ListenerOptions = { signal?: AbortSignal }

/** A Yjs doc that a telefunction returned: every page and server that has it open shares it. */
class PageDoc extends Y.Doc {
  /** @internal */
  readonly _carets: PageCarets
  private isReconnecting = false
  /** What it closed with, none while it is open. */
  private closed: { err: Error | null } | null = null
  /** The page's connection, none on a server. */
  private channel: PageChannel | null = null
  private readonly changeListeners = new Listeners<() => void>()
  private readonly closeListeners = new Listeners<(err: Error | null) => void>()
  private readonly disconnectListeners = new Listeners<() => void>()
  private readonly reconnectListeners = new Listeners<() => void>()
  private readonly errorListeners = new Listeners<(error: unknown) => void>()

  /** @internal */
  constructor(roomId: string, guid: string) {
    super({ guid })
    this._carets = new PageCarets(roomId)
    this.on('update', () => this.tell(this.changeListeners))
    this.on('destroy', () => {
      this.changeListeners.clear()
      this.closeListeners.clear()
      this.disconnectListeners.clear()
      this.reconnectListeners.clear()
      this.errorListeners.clear()
    })
  }

  /** The Yjs awareness of the doc, for your editor: the carets of everyone in the room who has the doc open, and yours
   *  if you pass `me`, until `me` leaves the room. You get the same one each time you ask. */
  awareness(me?: Me): Awareness {
    if (me) return awarenessOf(this, me)
    return watchingAwareness(this)
  }

  /** Leaves the doc: it closes here once your edits are sent, and stays open for everyone else. */
  async leave(): Promise<void> {
    // An edit whose callback leaves is sent first
    await Promise.resolve()
    if (!this.isClosed) await this.disconnect()
    // After a lost connection, it could open again
    if (!this.isDestroyed) super.destroy()
  }

  /** Closes it here, once its edits are sent. */
  protected async disconnect(): Promise<void> {
    await this.channel?.close()
  }

  /** The same as `leave()`. */
  override destroy(): void {
    this.leave().catch((error) => this.report(error))
  }

  /** `false` while Telefunc reconnects, and once the doc is closed. On a server, `true` until it is closed. */
  get isConnected(): boolean {
    return !this.isReconnecting && !this.isClosed
  }

  /** Whether the doc closed: it gets no more changes, and sends none. */
  get isClosed(): boolean {
    return this.closed !== null
  }

  /** Calls `callback` when the content, `isConnected` or `isClosed` changed. */
  readonly onChange = (callback: () => void, options?: ListenerOptions): (() => void) => {
    return this.changeListeners.add(callback, options)
  }

  /** Calls `callback` when the doc closed: with `null` after `Doc.close()` or `leave()`, an `Abort` if the call was aborted
   *  or the page lost read access, or a `NetworkError` if disconnected. After that one, call your telefunction again:
   *  it returns this same doc, open again. An error after `leave()` says that your last edits may be lost. On a server, a
   *  `NetworkError` if it lost its connection to the backend, or an error if it edited a doc that had already closed. */
  readonly onClose = (callback: (err: Error | null) => void, options?: ListenerOptions): (() => void) => {
    if (this.closed && !options?.signal?.aborted) this.call(callback, this.closed.err)
    return this.closeListeners.add(callback, options)
  }

  /** Calls `callback` when the connection dropped, which Telefunc tries to restore. Never on a server. */
  readonly onDisconnect = (callback: () => void, options?: ListenerOptions): (() => void) => {
    return this.disconnectListeners.add(callback, options)
  }

  /** Calls `callback` when the connection is back. */
  readonly onReconnect = (callback: () => void, options?: ListenerOptions): (() => void) => {
    return this.reconnectListeners.add(callback, options)
  }

  /** Calls `callback` when a change of this page was undone: refused by the `edit` function, or too large to send. */
  readonly onError = (callback: (error: unknown) => void, options?: ListenerOptions): (() => void) => {
    return this.errorListeners.add(callback, options)
  }

  /** @internal */
  _open(channel: PageChannel): void {
    this._carets.connect(channel)
    this.channel = channel
    this.isReconnecting = false
    this.closed = null
    channel.onDisconnect(
      whileHeld(this, (doc) => {
        doc.isReconnecting = true
        doc.tell(doc.changeListeners)
        doc.tell(doc.disconnectListeners)
      }),
    )
    channel.onReconnect(
      whileHeld(this, (doc) => {
        doc.isReconnecting = false
        doc.tell(doc.changeListeners)
        doc.tell(doc.reconnectListeners)
      }),
    )
    this.tell(this.changeListeners)
    this.emit('sync', [true, this])
  }

  /** @internal The connection is gone: the doc can open again. */
  _lose(err: Error): void {
    this._carets.disconnected()
    this.emit('sync', [false, this])
    this.closeWith(err)
  }

  /** @internal For good. */
  _close(err: Error | null): void {
    this._carets.disconnected()
    this.closeWith(err)
    super.destroy()
  }

  private closeWith(err: Error | null): void {
    this.closed = { err }
    this.tell(this.changeListeners)
    this.tell(this.closeListeners, err)
  }

  /** @internal */
  _fail(error: unknown): void {
    if (this.errorListeners.size === 0) this.report(error)
    this.tell(this.errorListeners, error)
  }

  protected report(error: unknown): void {
    console.error(error)
  }

  private tell<Args extends unknown[]>(listeners: Listeners<(...args: Args) => void>, ...args: Args): void {
    for (const { listener } of listeners.list()) if (listener) this.call(listener, ...args)
  }

  private call<Args extends unknown[]>(callback: (...args: Args) => void, ...args: Args): void {
    invokeChannelListener(callback, args, (error) => this.report(error))
  }
}
