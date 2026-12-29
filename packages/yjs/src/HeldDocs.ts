export { HeldDocs }

import * as Y from 'yjs'

/** The docs that `Doc.open()` returned, for as long as the app holds them. The class is the origin of what it brings to
 *  them. */
class HeldDocs {
  private readonly refs = new Set<WeakRef<Y.Doc>>()

  /** Returns whether it is new, and then gives it what `doc` holds. */
  add(held: Y.Doc, doc: Y.Doc): boolean {
    if (this.all.includes(held)) return false
    this.refs.add(new WeakRef(held))
    Y.applyUpdate(held, Y.encodeStateAsUpdate(doc), HeldDocs)
    return true
  }

  /** An edit that one of them may have made itself: `origin`. */
  apply(update: Uint8Array, origin: unknown): void {
    for (const held of this.all) if (held !== origin) Y.applyUpdate(held, update, HeldDocs)
  }

  destroy(): void {
    for (const held of this.all) held.destroy()
  }

  private get all(): Y.Doc[] {
    const all: Y.Doc[] = []
    for (const ref of this.refs) {
      const held = ref.deref()
      if (held) all.push(held)
      else this.refs.delete(ref)
    }
    return all
  }
}
