export { Draft, authorOf }

import * as Y from 'yjs'
import { LIMITS } from './limits'
import { PROBLEMS } from './problems'
import { codeOf } from './shared'

/** Takes one person's edits before the room's document does, to see what they would change. */
class Draft {
  private readonly draft = new Y.Doc()
  private readonly texts: ReadonlySet<unknown>
  private bytes = 0

  constructor(
    doc: Y.Doc,
    private readonly author: number,
  ) {
    this.texts = new Set(PROBLEMS.map(({ id }) => codeOf(this.draft, id)))
    Y.applyUpdate(this.draft, Y.encodeStateAsUpdate(doc))
    this.bytes = this.size()
    doc.on('update', (update: Uint8Array) => {
      Y.applyUpdate(this.draft, update)
      this.bytes += update.length
    })
  }

  /** Whether `update` only writes code, as `author`. A draft that refused one isn't of use any longer. */
  accepts(update: Uint8Array): boolean {
    let writesOnlyCode = true
    this.draft.once('afterTransaction', ({ changed }: Y.Transaction) => {
      writesOnlyCode = [...changed.keys()].every((type) => this.texts.has(type))
    })
    try {
      if (!Y.decodeUpdate(update).structs.every(({ id }) => id.client === this.author)) return false
      Y.applyUpdate(this.draft, update)
    } catch {
      return false
    }
    // An edit that builds on one nobody has would wait here, and change the text whenever that one arrives
    const { pendingStructs, pendingDs } = this.draft.store
    return writesOnlyCode && !pendingStructs && !pendingDs && this.isPlain() && this.isSmall(update)
  }

  /** Whether each code has nothing but characters in it, which editors rely on, and not too many. */
  private isPlain(): boolean {
    return PROBLEMS.every(({ id }) => {
      const code = codeOf(this.draft, id)
      return code.toString().length === code.length && code.length <= 2 * LIMITS.codeLength
    })
  }

  private isSmall(update: Uint8Array): boolean {
    this.bytes += update.length
    if (this.bytes > LIMITS.docBytes) this.bytes = this.size()
    return this.bytes <= LIMITS.docBytes
  }

  private size(): number {
    return Y.encodeStateAsUpdate(this.draft).length
  }
}

/** The Yjs client id that only the page with this key can write as. Others see the id, not the key. */
async function authorOf(key: string): Promise<number> {
  const hash = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(key))
  // As many bits as a number holds
  return Number(new DataView(hash).getBigUint64(0) >> 11n)
}
