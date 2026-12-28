export { Doc }

import * as Y from 'yjs'
import { allow, assertUsage, PERMISSIONS, type DocPermissions } from './allow.js'

/** A Yjs doc that a telefunction can return: every page and server that has a doc of the same `id` open shares it. */
class Doc extends Y.Doc {
  /** @internal */
  [PERMISSIONS]: DocPermissions | null = null
  private readonly errorListeners = new Set<(error: unknown) => void>()

  constructor(id: string) {
    assertUsage(typeof id === 'string' && id !== '', 'new Doc(id): `id` should be a non-empty string')
    super({ guid: id })
  }

  /** Says what the page you return `doc` to may do. Call it before you return `doc`. */
  static allow(doc: Doc, permissions: DocPermissions): void {
    allow(doc, permissions)
  }

  /** Calls `callback` when an edit of this page failed and was taken back. */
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
