export { takeBack, onlyOnPage, blankUpdate, skipTakenBack }
export type { Ranges }

import * as Y from 'yjs'

type Ranges = ReturnType<typeof Y.createDeleteSet>
type Refused = {
  /** The refused edits inserted all that this page inserted from this clock on. */
  insertedFrom: number
  deletions: Ranges
  origin: unknown
}

/** Makes `doc` as if this page had never made the refused edits. No one else knows them, so no trace may stay that a
 *  later edit could refer to, or that would decide which value of a map's key wins.
 *
 *  Yjs can only undo by inserting copies. So it undoes, which shows in the editors, and then the originals silently
 *  take the place of the copies. */
function takeBack(doc: Y.Doc, { insertedFrom, deletions, origin }: Refused): void {
  forgetCopies(doc, insertedFrom)
  const deletionsInAnswer: Ranges[] = []
  const onUpdate = (_update: Uint8Array, by: unknown, _doc: Y.Doc, { deleteSet }: Y.Transaction) => {
    if (by !== origin) deletionsInAnswer.push(deleteSet)
  }
  doc.on('update', onUpdate)
  undo(doc, { insertedFrom, deletions, origin })
  doc.off('update', onUpdate)
  doc.transact((transaction) => {
    blankOut(transaction, insertedFrom)
    for (const deleted of [deletions, ...deletionsInAnswer]) restore(transaction, deleted)
  }, origin)
}

function undo(doc: Y.Doc, { insertedFrom, deletions, origin }: Refused): void {
  const undoManager = new Y.UndoManager([...doc.share.values()], { captureTransaction: () => false })
  undoManager.undoStack = [{ insertions: insertedSince(doc, insertedFrom), deletions, meta: new Map() }]
  doc.transact(() => undoManager.undo(), origin)
  undoManager.destroy()
}

function insertedSince({ store, clientID }: Y.Doc, clock: number): Ranges {
  const inserted = Y.createDeleteSet()
  const len = Y.getState(store, clientID) - clock
  if (len > 0) inserted.clients.set(clientID, [{ clock, len }])
  return inserted
}

/** Replaces what this page inserted from `clock` on by a blank, so that its later pieces are numbered without a gap. */
function blankOut(transaction: Y.Transaction, clock: number): void {
  const { doc } = transaction
  const structs = doc.store.clients.get(doc.clientID)
  const len = Y.getState(doc.store, doc.clientID) - clock
  if (!structs || len === 0) return
  Y.iterateDeletedStructs(transaction, insertedSince(doc, clock), (item) => {
    if (item instanceof Y.Item) unlink(item)
  })
  structs.splice(Y.findIndexSS(structs, clock))
  structs.push(new Y.GC(Y.createID(doc.clientID, clock), len))
}

/** Yjs undoes a deletion once, and remembers its copy. A copy that this page inserted from `clock` on goes. */
function forgetCopies({ store, clientID }: Y.Doc, clock: number): void {
  for (const item of [...store.clients.values()].flat()) {
    if (!(item instanceof Y.Item) || !item.redone) continue
    if (item.redone.client === clientID && item.redone.clock >= clock) item.redone = null
  }
}

function unlink(item: Y.Item): void {
  const { left, right, parentSub } = item
  const parent = parentOf(item)
  if (left) left.right = right
  else if (parentSub === null) parent._start = right
  if (right) right.left = left
  else if (parentSub !== null) {
    if (left) parent._map.set(parentSub, left)
    else parent._map.delete(parentSub)
  }
  if (!item.deleted) addLength(item, -item.length)
}

function restore(transaction: Y.Transaction, deletions: Ranges): void {
  Y.iterateDeletedStructs(transaction, deletions, (item) => {
    if (!(item instanceof Y.Item) || !item.deleted) return
    item.deleted = false
    item.redone = null
    addLength(item, item.length)
  })
}

function addLength(item: Y.Item, length: number): void {
  const parent = parentOf(item)
  if (item.countable && item.parentSub === null) parent._length += length
  // Yjs's cache of positions
  if (parent._searchMarker) parent._searchMarker = []
}

function parentOf({ parent }: Y.Item): Y.AbstractType<unknown> {
  if (!(parent instanceof Y.AbstractType)) throw new Error('A piece of a doc has a parent once it is in the doc')
  return parent
}

/** What is deleted in `doc` and not in `deletions`. */
function onlyOnPage(doc: Y.Doc, deletions: Ranges): Ranges {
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

/** An update that inserts nothing in the place of what this page inserted between two clocks. */
function blankUpdate(clientID: number, from: number, to: number): Uint8Array | null {
  if (to <= from) return null
  const blank = new Y.Doc()
  blank.store.clients.set(clientID, [new Y.GC(Y.createID(clientID, from), to - from)])
  return Y.encodeStateAsUpdate(blank)
}

/** Keeps an app's undo from inserting a second copy of a piece whose deletion was taken back. */
function skipTakenBack(doc: Y.Doc): void {
  doc.on('beforeTransaction', (transaction) => {
    const { origin } = transaction
    if (!(origin instanceof Y.UndoManager)) return
    for (const step of [...origin.undoStack, ...origin.redoStack]) {
      step.deletions = stillDeleted(transaction, step.deletions)
    }
  })
}

function stillDeleted(transaction: Y.Transaction, deletions: Ranges): Ranges {
  const still = Y.createDeleteSet()
  Y.iterateDeletedStructs(transaction, deletions, ({ id, length, deleted }) => {
    if (!deleted) return
    const ranges = still.clients.get(id.client) ?? []
    ranges.push({ clock: id.clock, len: length })
    still.clients.set(id.client, ranges)
  })
  return still
}
