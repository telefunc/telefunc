export { onOpenDoc, onOpenReadOnly, onOpenChecked }

import { Room } from '@telefunc/room'
import { Doc } from '@telefunc/yjs'

async function onOpenDoc(id: string, userName: string) {
  const doc = new Doc(id)
  Doc.allow(doc, { edit: true })
  const room = await Room.getOrCreate(id)
  Room.allow(room, { presence: true })
  const me = await room.join({ meta: { name: userName } })
  return { doc, me }
}

async function onOpenReadOnly(id: string) {
  const doc = new Doc(id)
  doc.getText('content').insert(0, 'initial')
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

/** A doc whose page may read and edit it until `setRights()` says otherwise. */
async function onOpenChecked(id: string) {
  const may = { read: true, edit: true }
  const doc = new Doc(id)
  Doc.allow(doc, { read: () => may.read, edit: async () => may.edit })
  return {
    doc,
    setRights(rights: { read?: boolean; edit?: boolean }) {
      Object.assign(may, rights)
    },
    pushFromServer() {
      doc.getText('content').insert(0, 'secret ')
    },
    readServerText() {
      return doc.getText('content').toString()
    },
  }
}
