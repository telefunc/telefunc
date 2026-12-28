export { AppStore, STORE }
export type { DocStore, StoredDoc }

import { raceTimeout } from 'telefunc/__internal'
import type * as Y from 'yjs'
import { SAVE_AT_MOST_MS } from './DocLife.js'
import { assertUsage } from './permissions.js'
import { withoutContext } from './withoutContext.js'

/** Where your app stores a doc. The `load` and `save` of one user run for everyone who has the doc open, so
 *  `getContext()` isn't available in them. */
type DocStore = {
  /** Returns what `save` stored last, or `null` if there is nothing yet. */
  load: () => Uint8Array | null | Promise<Uint8Array | null>
  /** Stores `bytes`, the whole doc. If it throws or takes over 30 seconds, it runs again later. */
  save: (bytes: Uint8Array) => unknown
}

// On the doc itself, as an app and a library of its may each load a copy of this package
const STORE = Symbol.for('telefunc.yjs.store')
type StoredDoc = Y.Doc & { [STORE]?: AppStore }

/** The `load` and `save` of the app, for one doc. */
class AppStore {
  /** Whether the app had the doc. If it has it no longer, the doc was deleted. */
  private wasStored = false

  constructor(private readonly store: DocStore) {
    assertUsage(typeof store.load === 'function', 'Doc.open() load should be a function')
    assertUsage(typeof store.save === 'function', 'Doc.open() save should be a function')
  }

  async load(): Promise<Uint8Array | null | 'deleted'> {
    const bytes = await withoutContext(() => this.store.load())
    assertUsage(
      bytes === null || bytes instanceof Uint8Array,
      'Doc.open() load should return the bytes that save stored, or null if there are none',
    )
    if (!bytes && this.wasStored) return 'deleted'
    if (bytes) this.wasStored = true
    return bytes
  }

  async save(bytes: Uint8Array): Promise<void> {
    const saved = withoutContext(() => this.store.save(bytes))
    // No server saves or closes the doc meanwhile, so one that hangs would block them all
    await raceTimeout(saved, SAVE_AT_MOST_MS, () => {
      throw new Error('[@telefunc/yjs] Doc.open() save took over 30 seconds, so it runs again')
    })
    this.wasStored = true
  }
}
