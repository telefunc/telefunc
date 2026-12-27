export { onOpenDoc, onOpenReadOnly, onOpenChecked }

import * as Y from 'yjs'
import { Room } from '@telefunc/room'
import { allow } from '@telefunc/yjs'

async function onOpenDoc(guid: string, userName: string) {
  const doc = new Y.Doc({ guid })
  const room = await Room.getOrCreate(guid)
  Room.allow(room, { presence: true })
  const me = await room.join({ meta: { name: userName } })
  return { doc, me }
}

async function onOpenReadOnly(guid: string) {
  const doc = new Y.Doc({ guid })
  doc.getText('content').insert(0, 'initial')
  allow(doc, { read: true })
  return {
    doc,
    pushFromServer() {
      const text = doc.getText('content')
      text.insert(text.length, ' server')
    },
    readServerText() {
      return doc.getText('content').toString()
    },
  }
}

/** A doc whose page may read and edit it until `revoke()`. */
async function onOpenChecked(guid: string) {
  const may = { read: true, edit: true }
  const doc = new Y.Doc({ guid })
  allow(doc, { read: () => may.read, edit: async () => may.edit })
  return {
    doc,
    revoke(right: 'read' | 'edit') {
      may[right] = false
    },
    pushFromServer() {
      doc.getText('content').insert(0, 'secret ')
    },
    readServerText() {
      return doc.getText('content').toString()
    },
  }
}
