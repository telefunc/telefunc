export { readOnly, isReadOnly }

import type * as Y from 'yjs'

// On the doc itself, as an app and a library of its may each load a copy of this package
const READ_ONLY = Symbol.for('telefunc.yjs.readOnly')

/** Returns `doc`, marked so that browsers get its changes while the server ignores theirs. */
function readOnly(doc: Y.Doc): Y.Doc {
  return Object.assign(doc, { [READ_ONLY]: true })
}

function isReadOnly(doc: Y.Doc): boolean {
  return READ_ONLY in doc
}
