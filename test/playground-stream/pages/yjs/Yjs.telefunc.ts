export { onOpenDoc, onOpenReadOnly }

import * as Y from 'yjs'
import { Awareness } from 'y-protocols/awareness'
import { readOnly } from '@telefunc/yjs'

async function onOpenDoc(guid: string, userName: string) {
  const doc = new Y.Doc({ guid })
  const awareness = new Awareness(doc)
  awareness.setLocalStateField('user', { name: userName })
  return { doc, awareness }
}

async function onOpenReadOnly(guid: string) {
  const doc = new Y.Doc({ guid })
  doc.getText('content').insert(0, 'initial')
  return {
    doc: readOnly(doc),
    pushFromServer() {
      const text = doc.getText('content')
      text.insert(text.length, ' server')
    },
    readServerText() {
      return doc.getText('content').toString()
    },
  }
}
