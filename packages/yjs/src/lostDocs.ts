export { keepLost, takeLost }

import type { Edits } from './contracts.js'
import type { PageEdits } from './PageEdits.js'

/** The page's docs whose connection was lost, the last one at the end. Each waits for a telefunction to return a doc of
 *  the same ID. */
const lostDocs = new Set<WeakRef<PageEdits>>()

function keepLost(pageEdits: PageEdits): void {
  lostDocs.add(new WeakRef(pageEdits))
}

/** The doc of `guid` that is to go on. Where the page has several, a preview keeps its own, and React's Strict Mode
 *  leaves behind the first one it opened. */
function takeLost(guid: string, edits: Edits): PageEdits | undefined {
  const waiting: WeakRef<PageEdits>[] = []
  for (const ref of lostDocs) {
    const doc = ref.deref()?.doc
    if (!doc || doc.isDestroyed) lostDocs.delete(ref)
    else if (doc.guid === guid) waiting.unshift(ref)
  }
  const taken = waiting.find((ref) => ref.deref()?.edits === edits) ?? waiting[0]
  if (!taken) return
  lostDocs.delete(taken)
  return taken.deref()
}
