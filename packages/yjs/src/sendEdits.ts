export { sendEdits }

import type { ClientReviverContext } from 'telefunc/client'
import * as Y from 'yjs'
import { updateMessage } from './syncMessages.js'
import { dropDeleted, keepDeleted, undo } from './undo.js'

type Channel = ReturnType<ClientReviverContext['createChannel']>

/** Sends the page's edits of `doc` over `channel`. One too large to send is undone on the page, and only that one. */
function sendEdits(doc: Y.Doc, channel: Channel): void {
  let refused: Y.Transaction[] = []
  let refusal: unknown

  keepDeleted(doc)
  doc.on('update', (update, origin, _doc, edit) => {
    if (origin !== channel && !channel.isClosed) {
      try {
        void channel.sendBinary(updateMessage(update))
      } catch (err) {
        refused.push(edit)
        refusal = err
        // An editor misses what changes in the doc while it applies its own edit
        if (refused.length === 1) queueMicrotask(undoRefused)
        return
      }
    }
    dropDeleted(doc, edit)
  })

  function undoRefused(): void {
    const edits = refused
    const [first] = edits
    if (!first) return
    refused = []
    undo(doc, edits, channel)
    for (const edit of edits) dropDeleted(doc, edit)
    // The page's later edits build on the refused ones, which are small now that their content is gone
    const update = Y.encodeStateAsUpdate(doc, Y.encodeStateVector(first.beforeState))
    try {
      void channel.sendBinary(updateMessage(update))
    } catch {
      channel.abort()
    }
    throw refusal
  }
}
