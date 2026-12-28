export { undo, keepDeleted, dropDeleted }

import * as Y from 'yjs'

/** Takes back `edits` of `doc`, whose deleted content it still holds, in a transaction of `origin`. */
function undo(doc: Y.Doc, edits: Y.Transaction[], origin: unknown): void {
  const undoManager = new Y.UndoManager([...doc.share.values()], { captureTransaction: () => false })
  undoManager.undoStack = edits.map((edit) => ({
    insertions: insertionsOf(edit),
    deletions: edit.deleteSet,
    meta: new Map(),
  }))
  doc.transact(() => {
    while (undoManager.undo());
  }, origin)
  undoManager.destroy()
}

function insertionsOf({ beforeState, afterState }: Y.Transaction) {
  const insertions = Y.createDeleteSet()
  for (const [client, end] of afterState) {
    const clock = beforeState.get(client) ?? 0
    if (end > clock) insertions.clients.set(client, [{ clock, len: end - clock }])
  }
  return insertions
}

/** Makes `doc` hold what each edit deletes until `dropDeleted()`. */
function keepDeleted(doc: Y.Doc): void {
  let edit: Y.Transaction
  doc.on('afterTransaction', (transaction) => {
    edit = transaction
  })
  // What an edit inserts and deletes again would be sent for nothing
  doc.gcFilter = ({ id }) => id.clock >= (edit.beforeState.get(id.client) ?? 0)
}

function dropDeleted(doc: Y.Doc, edit: Y.Transaction): void {
  if (doc.gc) Y.tryGc(edit.deleteSet, doc.store, () => true)
}
