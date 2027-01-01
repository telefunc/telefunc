export { HeldDocs }

import * as Y from 'yjs'
import type { PageDoc } from '../page/PageDoc.js'

/** The docs that `Doc.open()` returned, for as long as the app holds them. */
class HeldDocs {
  // A library may open its docs with a second copy of this package.
  static readonly origin = Symbol.for('telefunc.yjs.heldDocs')
  private readonly refs = new Set<WeakRef<PageDoc>>()

  /** Returns whether it is new, and then gives it what `doc` holds. */
  add(held: PageDoc, doc: Y.Doc): boolean {
    if (this.held().includes(held)) return false
    this.refs.add(new WeakRef(held))
    Y.applyUpdate(held, Y.encodeStateAsUpdate(doc), HeldDocs.origin)
    return true
  }

  /** An edit that one of them may have made itself: `origin`. */
  apply(update: Uint8Array, origin: unknown): void {
    for (const held of this.held()) if (held !== origin) Y.applyUpdate(held, update, HeldDocs.origin)
  }

  close(err: Error | null): void {
    for (const held of this.held()) held._close(err)
  }

  /** Those that the app still holds and didn't leave; it forgets the others. */
  private held(): PageDoc[] {
    const docs: PageDoc[] = []
    for (const ref of this.refs) {
      const held = ref.deref()
      if (held && !held.isDestroyed) docs.push(held)
      else this.refs.delete(ref)
    }
    return docs
  }
}
