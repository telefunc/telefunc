export { snapshotOf, holdsMore, missingIn, deletedOnlyIn }
export type { Ranges }

import * as Y from 'yjs'

type Ranges = ReturnType<typeof Y.createDeleteSet>

function snapshotOf(update: Uint8Array): Y.Snapshot {
  const doc = new Y.Doc()
  Y.applyUpdate(doc, update)
  return Y.snapshot(doc)
}

/** Whether `doc` holds a piece or a deletion that a doc at `snapshot` lacks. The blank of a take-back is neither. */
function holdsMore(doc: Y.Doc, { sv, ds }: Y.Snapshot): boolean {
  if (deletedOnlyIn(doc, ds).clients.size > 0) return true
  return [...doc.store.clients.values()].flat().some((item) => {
    const { client, clock } = item.id
    return item instanceof Y.Item && clock + item.length > (sv.get(client) ?? 0)
  })
}

/** What is deleted in `doc` and not in `deletions`. */
function deletedOnlyIn(doc: Y.Doc, deletions: Ranges): Ranges {
  const only = Y.createDeleteSet()
  doc.transact((transaction) => {
    // Splits what is deleted here as one piece, and there only in part
    Y.iterateDeletedStructs(transaction, deletions, () => {})
    for (const [client, structs] of doc.store.clients) {
      const ranges = structs
        .filter((item) => item instanceof Y.Item && item.deleted && !Y.isDeleted(deletions, item.id))
        .map(({ id, length }) => ({ clock: id.clock, len: length }))
      if (ranges.length > 0) only.clients.set(client, ranges)
    }
  })
  return only
}

function missingIn(snapshot: Y.Snapshot, doc: Y.Doc): Uint8Array {
  return Y.encodeStateAsUpdate(doc, Y.encodeStateVector(snapshot.sv))
}
