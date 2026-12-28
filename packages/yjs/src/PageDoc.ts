export { PageDoc }

import * as Y from 'yjs'
import { assertUsage, PERMISSIONS, type DocPermissions } from './permissions.js'

/** A Yjs doc that a telefunction can return: every page and server that has a doc of the same `id` open shares it. */
class PageDoc extends Y.Doc {
  /** @internal */
  [PERMISSIONS]: DocPermissions | null = null
  private readonly errorListeners = new Set<(error: unknown) => void>()

  constructor(id: string) {
    assertUsage(typeof id === 'string' && id !== '', 'new Doc(id): `id` should be a non-empty string')
    super({ guid: id })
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
      'Call Doc.allow() once, before you return the doc: make a `new Doc(id)` in each call of your telefunction',
    )
    doc[PERMISSIONS] = { edit, read }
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
