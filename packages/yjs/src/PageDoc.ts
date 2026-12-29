export { PageDoc }

import type { LocalParticipant } from '@telefunc/room'
import type { Awareness } from 'y-protocols/awareness'
import * as Y from 'yjs'
import { awarenessOf, watchingAwareness } from './awareness.js'
import { PageCarets } from './PageCarets.js'
import { assertUsage, PERMISSIONS, type DocPermissions } from './permissions.js'

/** A Yjs doc that a telefunction returned: every page and server that has it open shares it. */
class PageDoc extends Y.Doc {
  /** @internal */
  [PERMISSIONS]: DocPermissions | null = null
  /** @internal */
  readonly _carets: PageCarets
  private readonly errorListeners = new Set<(error: unknown) => void>()

  /** @internal */
  constructor(roomId: string, name: string) {
    super({ guid: JSON.stringify([roomId, name]) })
    this._carets = new PageCarets(roomId)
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

  /** Calls `callback` when a change of this page was undone: refused by the `edit` function, or too large to send. */
  onError(callback: (error: unknown) => void): () => void {
    this.errorListeners.add(callback)
    return () => void this.errorListeners.delete(callback)
  }

  /** @internal */
  _fail(error: unknown): void {
    if (this.errorListeners.size === 0) console.error(error)
    for (const callback of this.errorListeners) callback(error)
  }
}
