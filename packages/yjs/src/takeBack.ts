export { takeBack, isOfTakenBack, holdsMore, onlyOnPage, blankUpdate, skipTakenBack }
export type { Ranges }

import * as Y from 'yjs'

type Ranges = ReturnType<typeof Y.createDeleteSet>
type NestedType = Y.ContentType['type']
/** By the content of the deleted ones. */
type ShownTypes = Map<Y.ContentType, NestedType>
type Failed = {
  /** What `doc` held before them: how much each client had inserted. */
  before: Map<number, number>
  deletions: Ranges
  origin: unknown
}

/** Makes `doc` as if this page had never made the failed edits. No one else knows them, so no trace may stay that a
 *  later edit could refer to, or that would decide which value of a map's key wins.
 *
 *  Yjs can only undo by inserting copies. So it undoes, which shows in the editors, and then the originals silently
 *  take the place of the copies. */
function takeBack(doc: Y.Doc, { before, deletions, origin }: Failed): void {
  const insertions = insertedSince(doc, before)
  forgetCopies(doc, insertions)
  const deletionsInAnswer: Ranges[] = []
  const onUpdate = (_update: Uint8Array, by: unknown, _doc: Y.Doc, { deleteSet }: Y.Transaction) => {
    if (by !== origin) deletionsInAnswer.push(deleteSet)
  }
  doc.on('update', onUpdate)
  const shownTypes = undo(doc, insertions, deletions, origin)
  doc.off('update', onUpdate)
  doc.transact((transaction) => {
    remove(transaction, insertedSince(doc, before))
    for (const deleted of [deletions, ...deletionsInAnswer]) restore(transaction, deleted)
    for (const [content, type] of shownTypes) replaceType(content, type)
  }, origin)
}

/** Returns the nested types that it showed in the place of deleted ones: an app that observes `doc` got these. */
function undo(doc: Y.Doc, insertions: Ranges, deletions: Ranges, origin: unknown): ShownTypes {
  const undoManager = new Y.UndoManager([...doc.share.values()], { captureTransaction: () => false })
  undoManager.undoStack = [{ insertions, deletions, meta: new Map() }]
  const shownTypes = doc.transact((transaction) => {
    undoManager.undo()
    return findShownTypes(transaction, deletions)
  }, origin)
  undoManager.destroy()
  return shownTypes
}

function findShownTypes(transaction: Y.Transaction, deletions: Ranges): ShownTypes {
  const shownTypes: ShownTypes = new Map()
  Y.iterateDeletedStructs(transaction, deletions, (item) => {
    if (!(item instanceof Y.Item) || !(item.content instanceof Y.ContentType) || !item.redone) return
    const copy = Y.getItem(transaction.doc.store, item.redone)
    if (copy instanceof Y.Item && copy.content instanceof Y.ContentType) shownTypes.set(item.content, copy.content.type)
  })
  return shownTypes
}

function insertedSince({ store }: Y.Doc, before: Map<number, number>): Ranges {
  const inserted = Y.createDeleteSet()
  for (const client of store.clients.keys()) {
    const clock = before.get(client) ?? 0
    const len = Y.getState(store, client) - clock
    if (len > 0) inserted.clients.set(client, [{ clock, len }])
  }
  return inserted
}

/** Leaves a blank for what this page inserted, so that its later pieces are numbered without a gap. */
function remove(transaction: Y.Transaction, insertions: Ranges): void {
  const { store, clientID } = transaction.doc
  Y.iterateDeletedStructs(transaction, insertions, (item) => {
    if (item instanceof Y.Item) unlink(item)
  })
  for (const [client, [range]] of insertions.clients) {
    const structs = store.clients.get(client)
    if (!structs || !range) continue
    const [first] = structs.splice(Y.findIndexSS(structs, range.clock))
    // Yjs may have made one blank of an earlier one and the first of these
    let blankEnd = range.clock
    if (client === clientID) blankEnd += range.len
    if (first && first.id.clock < blankEnd) structs.push(new Y.GC(first.id, blankEnd - first.id.clock))
    if (structs.length === 0) store.clients.delete(client)
    // At the end, Yjs merges neighbors: it fails if it looks for one that is gone
    transaction.beforeState.set(client, Y.getState(store, client))
  }
  transaction._mergeStructs = transaction._mergeStructs.filter(({ id }) => id.clock < Y.getState(store, id.client))
}

/** Yjs undoes a deletion once, and remembers its copy. A copy that goes is forgotten. */
function forgetCopies({ store }: Y.Doc, insertions: Ranges): void {
  for (const item of [...store.clients.values()].flat()) {
    if (item instanceof Y.Item && item.redone && Y.isDeleted(insertions, item.redone)) item.redone = null
  }
}

/** Whether it inserts into a nested type that a take-back removed, which an app or an editor may still hold. The server
 *  can't place what is in a type that it doesn't know. */
function isOfTakenBack(edit: Y.Transaction): boolean {
  const { store } = edit.doc
  let isLost = false
  Y.iterateDeletedStructs(edit, insertedSince(edit.doc, edit.beforeState), (item) => {
    if (!(item instanceof Y.Item)) return
    const holder = parentOf(item)._item
    if (holder && holder.id.clock >= Y.getState(store, holder.id.client)) isLost = true
  })
  return isLost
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

/** Makes `type` the one that `content` holds, with all that is in it. The one it held leaves the doc. */
function replaceType(content: Y.ContentType, type: NestedType): void {
  const { _item, _map, _start, _length } = content.type
  for (const child of childrenOf(content.type)) child.parent = type
  Object.assign(content.type, { _item: type._item, _map: new Map(), _start: null, _length: 0 })
  Object.assign(type, { _item, _map, _start, _length })
  content.type = type
}

function childrenOf({ _start, _map }: NestedType): Y.Item[] {
  const children: Y.Item[] = []
  for (let item = _start; item; item = item.right) children.push(item)
  for (const value of _map.values()) {
    // Yjs keeps the earlier values of a key to the left of its last one
    for (let item: Y.Item | null = value; item; item = item.left) children.push(item)
  }
  return children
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

/** Whether `doc` holds a piece or a deletion that a doc at `snapshot` lacks. The blank of a take-back is neither. */
function holdsMore(doc: Y.Doc, { sv, ds }: Y.Snapshot): boolean {
  if (onlyOnPage(doc, ds).clients.size > 0) return true
  return [...doc.store.clients.values()].flat().some((item) => {
    const { client, clock } = item.id
    return item instanceof Y.Item && clock + item.length > (sv.get(client) ?? 0)
  })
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
