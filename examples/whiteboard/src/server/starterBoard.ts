export { starterBoard }

import * as Y from 'yjs'
import file from './starterBoard.excalidraw.json'

/** What a new board shows. To change it, draw another in Excalidraw, and save it over the JSON file. */
function starterBoard(): Uint8Array {
  const doc = new Y.Doc()
  // The same for everyone, so that two people who open a new board at once don't get everything twice
  doc.clientID = 1
  const elements = doc.getMap('elements')
  doc.transact(() => {
    for (const element of file.elements) elements.set(element.id, element)
  })
  return Y.encodeStateAsUpdate(doc)
}
