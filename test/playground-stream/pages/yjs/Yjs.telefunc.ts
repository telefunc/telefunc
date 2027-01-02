export { onOpenDoc, onWatchDoc, onOpenReadOnly, onOpenChecked, onOpenStored, onIsStored, onDeleteStored }

import { Room } from '@telefunc/room'
import { Doc } from '@telefunc/yjs'
import { Abort } from 'telefunc'

async function onOpenDoc(id: string, userName: string) {
  const room = await Room.getOrCreate(id)
  const doc = await Doc.open({ room, name: 'text' })
  Doc.allow(doc, { edit: true })
  Room.allow(room, { presence: true })
  const me = await room.join({ meta: { name: userName } })
  return { doc, me }
}

/** For a page that joins later, or never. */
async function onWatchDoc(id: string) {
  const room = await Room.getOrCreate(id)
  const doc = await Doc.open({ room, name: 'text' })
  Room.allow(room, { join: true, meta: true, presence: true })
  return { room, doc }
}

const stored = new Map<string, Uint8Array>()

async function onOpenStored(id: string) {
  const doc = await Doc.open({
    room: await Room.getOrCreate(id),
    name: 'text',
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
  await Doc.close({ room: id, name: 'text' })
  stored.delete(id)
}

async function onOpenReadOnly(id: string) {
  const doc = await Doc.open({ room: await Room.getOrCreate(id), name: 'text' })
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
  const room = await Room.getOrCreate(id)
  const doc = await Doc.open({ room, name: 'text' })
  Doc.allow(doc, {
    edit: async () => may.edit,
    read() {
      if (!may.read) throw Abort('removed')
      return true
    },
  })
  return {
    room,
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
