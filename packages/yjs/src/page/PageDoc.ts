export { PageDoc }

import type { LocalParticipant } from '@telefunc/room'
import type { ClientReviverContext } from 'telefunc/client'
import { invokeChannelListener, Listeners } from 'telefunc/__internal'
import type { Awareness } from 'y-protocols/awareness'
import * as Y from 'yjs'
import { awarenessOf, watchingAwareness } from '../carets/awareness.js'
import { PageCarets } from '../carets/PageCarets.js'
import { assertUsage, PERMISSIONS, type DocPermissions } from '../shared/permissions.js'
import { whileHeld } from '../shared/whileHeld.js'

type Channel = Pick<
  ReturnType<ClientReviverContext['createChannel']>,
  'isClosed' | 'sendBinary' | 'onDisconnect' | 'onReconnect'
>
type ListenerOptions = { signal?: AbortSignal }

/** A Yjs doc that a telefunction returned: every page and server that has it open shares it. */
class PageDoc extends Y.Doc {
  /** @internal */
  [PERMISSIONS]: DocPermissions | null = null
  /** @internal */
  readonly _carets: PageCarets
  private isReconnecting = false
  /** What it closed with, none while it is open. */
  private closed: { err: Error | null } | null = null
  private readonly changeListeners = new Listeners<() => void>()
  private readonly closeListeners = new Listeners<(err: Error | null) => void>()
  private readonly disconnectListeners = new Listeners<() => void>()
  private readonly reconnectListeners = new Listeners<() => void>()
  private readonly errorListeners = new Listeners<(error: unknown) => void>()

  /** @internal */
  constructor(roomId: string, name: string) {
    super({ guid: JSON.stringify([roomId, name]) })
    this._carets = new PageCarets(roomId)
    this.on('update', () => this.tell(this.changeListeners))
  }

  /** Says what the page you return `doc` to may do. Call it before you return `doc`. */
  static allow(doc: PageDoc, { edit, read }: DocPermissions): void {
    assertUsage(
      edit === undefined || typeof edit === 'boolean' || typeof edit === 'function',
      'Doc.allow() edit should be a boolean or a function',
    )
    assertUsage(read === undefined || typeof read === 'function', 'Doc.allow() read should be a function')
    assertUsage(
      !doc[PERMISSIONS],
      'Call Doc.allow() once, before you return the doc: call Doc.open() in each call of your telefunction',
    )
    doc[PERMISSIONS] = { edit, read }
  }

  /** The Yjs awareness of the doc, for your editor: the carets of everyone in the room who has the doc open, and yours
   *  if you pass `me`, until `me` leaves the room. You get the same one each time you ask. */
  awareness(me?: Pick<LocalParticipant, 'id' | 'onLeave'>): Awareness {
    if (me) return awarenessOf(this, me)
    return watchingAwareness(this)
  }

  /** `false` while Telefunc reconnects, and once the doc is closed. */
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

  /** Calls `callback` when the doc closed: with `null` after `Doc.close()` or your `close()`, an `Abort` once the page may
   *  not read it any longer, or a `NetworkError` if the connection is gone. After that one, call your telefunction again:
   *  it returns this same doc, open again. */
  readonly onClose = (callback: (err: Error | null) => void, options?: ListenerOptions): (() => void) => {
    if (this.closed && !options?.signal?.aborted) this.call(callback, this.closed.err)
    return this.closeListeners.add(callback, options)
  }

  /** Calls `callback` when the connection dropped, which Telefunc tries to restore. */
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
  _open(channel: Channel): void {
    this._carets.connect(channel)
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
  }

  /** @internal */
  _close(err: Error | null): void {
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
