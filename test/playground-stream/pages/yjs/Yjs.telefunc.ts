export { onOpenDoc, onOpenReadOnly, onOpenChecked, onOpenStored, onIsStored, onDeleteStored }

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

const stored = new Map<string, Uint8Array>()

async function onOpenStored(id: string) {
  const doc = await Doc.open(id, {
    load: () => stored.get(id) ?? null,
    save: (bytes) => stored.set(id, bytes),
  })
  Doc.allow(doc, { edit: true })
  return doc
}

async function onIsStored(id: string) {
  return stored.has(id)
}

async function onDeleteStored(id: string) {
  await Doc.close(id)
  stored.delete(id)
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
