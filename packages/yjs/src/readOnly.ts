export { readOnly, isReadOnly }

import type * as Y from 'yjs'

const readOnlyDocs = new WeakSet<Y.Doc>()

/** Returns `doc`, marked so that browsers get its changes while the server ignores theirs. */
function readOnly(doc: Y.Doc): Y.Doc {
  readOnlyDocs.add(doc)
  return doc
}

function isReadOnly(doc: Y.Doc): boolean {
  return readOnlyDocs.has(doc)
}
