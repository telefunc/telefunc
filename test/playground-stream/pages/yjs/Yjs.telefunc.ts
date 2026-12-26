export { onOpenDoc, onOpenReadOnly }

import * as Y from 'yjs'
import { Room } from '@telefunc/room'
import { readOnly } from '@telefunc/yjs'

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
