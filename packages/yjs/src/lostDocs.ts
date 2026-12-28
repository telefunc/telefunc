export { keepLost, takeLost }

import type { Edits } from './contracts.js'
import type { PageEdits } from './PageEdits.js'

/** The page's docs whose connection was lost, the last one first. Each waits for a telefunction to return a doc of the
 *  same ID. */
let lostDocs: WeakRef<PageEdits>[] = []

function keepLost(pageEdits: PageEdits): void {
  lostDocs.unshift(new WeakRef(pageEdits))
}

/** The doc of `guid` that is to go on. Where the page has several, an editor and a preview each keep their own, and one
 *  that the app left without closing it is older than the one in use. */
function takeLost(guid: string, edits: Edits): PageEdits | undefined {
  const lost = lostDocs.flatMap((ref) => ref.deref() ?? []).filter(({ doc }) => !doc.isDestroyed)
  const waiting = lost.filter(({ doc }) => doc.guid === guid)
  const taken = waiting.find((pageEdits) => pageEdits.edits === edits) ?? waiting[0]
  lostDocs = lost.filter((pageEdits) => pageEdits !== taken).map((pageEdits) => new WeakRef(pageEdits))
  return taken
}
