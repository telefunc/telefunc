export { keepLost, takeLost }

import { getGlobalObject } from 'telefunc/__internal'
import type { Edits } from '../shared/contracts.js'
import type { PageEdits } from './PageEdits.js'

/** The page's docs whose connection was lost, until a telefunction returns one of the same ID. */
const { lostDocs } = getGlobalObject('yjs/page/lostDocs.ts', () => ({ lostDocs: new Set<WeakRef<PageEdits>>() }))

function keepLost(pageEdits: PageEdits): void {
  lostDocs.add(new WeakRef(pageEdits))
}

/** The lost doc of `guid` that goes on. A page can have several: an editor and a preview differ in `edits`, and of two
 *  alike, the last one lost is the one in use. */
function takeLost(guid: string, edits: Edits): PageEdits | undefined {
  let matching: WeakRef<PageEdits> | undefined
  let last: WeakRef<PageEdits> | undefined
  for (const ref of lostDocs) {
    const page = ref.deref()
    if (!page || page.doc.isDestroyed) lostDocs.delete(ref)
    else if (page.doc.guid === guid) {
      last = ref
      if (page.edits === edits) matching = ref
    }
  }
  const taken = matching ?? last
  if (!taken) return
  lostDocs.delete(taken)
  return taken.deref()
}
