export { AppStore }
export type { DocStore }

import { withoutContext } from 'telefunc/__internal'
import { assertUsage } from '../shared/assertUsage.js'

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
  constructor(private readonly store: DocStore) {
    assertUsage(typeof store.load === 'function', 'Doc.open() load should be a function')
    assertUsage(typeof store.save === 'function', 'Doc.open() save should be a function')
  }

  async load(): Promise<Uint8Array | null> {
    const bytes = await withoutContext(async () => await this.store.load())
    assertUsage(
      bytes === null || bytes instanceof Uint8Array,
      'Doc.open() load should return the bytes that save stored, or null if there are none',
    )
    return bytes
  }

  async save(bytes: Uint8Array): Promise<void> {
    await withoutContext(async () => await this.store.save(bytes))
  }
}
