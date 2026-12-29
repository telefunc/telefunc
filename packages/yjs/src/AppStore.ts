export { AppStore }
export type { DocStore }

import { assertUsage } from './permissions.js'
import { withoutContext } from './withoutContext.js'

/** Where your app stores a doc. The `load` and `save` of one user run for everyone who has the doc open, so
 *  `getContext()` isn't available in them. */
type DocStore = {
  /** Returns what `save` stored last, or `null` if there is nothing. It also runs before each `save`, so read it from
   *  your primary database. */
  load: () => Uint8Array | null | Promise<Uint8Array | null>
  /** Stores `bytes`, the whole doc. If it throws or takes over 30 seconds, it runs again later. */
  save: (bytes: Uint8Array) => unknown
}

/** The `load` and `save` of the app, for one doc. */
class AppStore {
  /** Whether the app had the doc as a server opened it. If it has it no longer, the doc was deleted. */
  private wasStored = false

  constructor(private readonly store: DocStore) {
    assertUsage(typeof store.load === 'function', 'Doc.open() load should be a function')
    assertUsage(typeof store.save === 'function', 'Doc.open() save should be a function')
  }

  async load({ isOpening }: { isOpening: boolean }): Promise<Uint8Array | null | 'deleted'> {
    const bytes = await withoutContext(() => this.store.load())
    assertUsage(
      bytes === null || bytes instanceof Uint8Array,
      'Doc.open() load should return the bytes that save stored, or null if there are none',
    )
    if (!bytes && this.wasStored) return 'deleted'
    if (bytes && isOpening) this.wasStored = true
    return bytes
  }

  async save(bytes: Uint8Array): Promise<void> {
    await withoutContext(() => this.store.save(bytes))
  }
}
