export { keepLost, takeLost, dropLost }

import type { PageEdits } from './PageEdits.js'

/** The page's docs whose connection was lost. Each waits for a telefunction to return a doc of the same ID. */
const lostDocs = new Set<WeakRef<PageEdits>>()

function keepLost(pageEdits: PageEdits): void {
  lostDocs.add(new WeakRef(pageEdits))
}

/** The doc of `guid` that has waited longest. */
function takeLost(guid: string): PageEdits | undefined {
  return take((pageEdits) => pageEdits.doc.guid === guid)
}

/** The app closed the doc that `channel` connected, which ends unless it has another connection. */
function dropLost(channel: object): void {
  take((pageEdits) => pageEdits.channel === channel)?.doc.destroy()
}

function take(isWanted: (pageEdits: PageEdits) => boolean): PageEdits | undefined {
  for (const ref of lostDocs) {
    const pageEdits = ref.deref()
    if (pageEdits && !isWanted(pageEdits)) continue
    lostDocs.delete(ref)
    if (pageEdits) return pageEdits
  }
}
