export { ReceivedEdits }

import * as Y from 'yjs'
import { applyEdit } from '../shared/pageMessages.js'
import type { ConnectedPage } from './ConnectedPage.js'
import { askRule, type Answer, type EditRule } from './permissions.js'
import { Servers } from './Servers.js'

/** Applies the edits of pages to the doc. An `edit` rule can read the doc with the edit first, in a copy. Copying a
 *  large doc can take 100 ms, so the copy is kept, and follows the doc. */
class ReceivedEdits {
  private copy: Y.Doc | null = null
  /** How many changes the doc had: a copy that a rule has in use doesn't follow them. */
  private changes = 0

  constructor(readonly doc: Y.Doc) {
    doc.on('update', (update: Uint8Array) => {
      this.changes++
      if (this.copy) Y.applyUpdate(this.copy, ownBytes(update))
    })
  }

  apply(message: Uint8Array, page: ConnectedPage): void {
    applyPageEdits(this.doc, [message], page)
  }

  /** What `rule` answered. The edits are applied together if that's `true`. */
  async applyIfAllowed(messages: Uint8Array[], page: ConnectedPage, rule: EditRule): Promise<Answer> {
    let after: Y.Doc | undefined
    let changesInCopy = 0
    const take = () => {
      changesInCopy = this.changes
      return this.takeCopy(messages, page)
    }
    const edit = {
      get after() {
        after ??= take()
        return after
      },
    }
    const answer = await askRule(() => rule(edit))
    if (answer !== true) return answer
    // First, as the app can change the doc again in answer to the edit
    if (after && this.changes === changesInCopy) this.copy = after
    applyPageEdits(this.doc, messages, page)
    return answer
  }

  /** While one rule has the kept copy, another one gets a new one. */
  private takeCopy(messages: Uint8Array[], page: ConnectedPage): Y.Doc {
    const copy = this.copy ?? copyOf(this.doc)
    this.copy = null
    // No event tells of an edit that Yjs put aside, as one before it is missing
    const { pendingStructs, pendingDs } = this.doc.store
    if (pendingStructs) Y.applyUpdateV2(copy, ownBytes(pendingStructs.update))
    if (pendingDs) Y.applyUpdateV2(copy, ownBytes(pendingDs))
    applyPageEdits(copy, messages.map(ownBytes), page)
    return copy
  }
}

/** Observers should see only the result the rule checked. */
function applyPageEdits(doc: Y.Doc, messages: Uint8Array[], origin: ConnectedPage): void {
  const { store } = doc
  const { pendingStructs, pendingDs } = store
  store.pendingStructs = null
  store.pendingDs = null
  try {
    doc.transact(() => {
      for (const message of messages) {
        applyEdit(doc, message, { origin })
        // No event tells of an edit that lacks the one before it, and everyone would load it
        store.pendingStructs = null
        store.pendingDs = null
      }
    }, origin)
  } finally {
    if (pendingStructs) Y.applyUpdateV2(doc, pendingStructs.update, Servers)
    if (pendingDs) Y.applyUpdateV2(doc, pendingDs, Servers)
  }
}

function copyOf(doc: Y.Doc): Y.Doc {
  const copy = new Y.Doc()
  Y.applyUpdate(copy, Y.encodeStateAsUpdate(doc))
  return copy
}

/** Yjs keeps views of the bytes it reads, and an app may change what it finds in `after`. */
function ownBytes(bytes: Uint8Array): Uint8Array {
  return new Uint8Array(bytes)
}
