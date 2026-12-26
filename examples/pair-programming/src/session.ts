export { openSession }
export type { Session }

import { close, createClient } from 'telefunc/client'
import '@telefunc/room/client'
import '@telefunc/yjs/client'
import '@telefunc/yjs/awareness'
import { nanoid } from 'nanoid'
import * as Y from 'yjs'
import { myRoom, rememberName, rememberRoom, savedName } from './visitor'
import type { Telefunctions } from './worker'

const api = createClient<Telefunctions>()
/** `doc` is the page's own document, which stays when a connection is replaced by another one. */
type Session = Awaited<ReturnType<typeof api.openRoom>> & { leave: () => Promise<void> }

const authorKey = nanoid()
const mine = new Y.Doc()

/** Joins the room, and keeps this page's document and the room's the same until the connection ends. */
async function openSession(): Promise<Session> {
  const opened = await api.openRoom({ roomId: myRoom(), authorKey, name: savedName() })
  const { room, me, doc, edits } = opened
  const { author } = me.meta
  rememberRoom(room.id)
  rememberName(me.meta.name)

  mine.guid = room.id
  mine.clientID = author
  const unsent = [writtenOffline(doc, author)]
  Y.applyUpdate(mine, Y.encodeStateAsUpdate(doc), doc)
  doc.on('update', (update: Uint8Array) => Y.applyUpdate(mine, update, doc))

  let isSending = false
  async function send(): Promise<void> {
    if (isSending) return
    isSending = true
    // What is written while an edit is on its way goes with the next one
    while (unsent.length > 0) await edits.sendBinary(Y.mergeUpdates(unsent.splice(0)), { ack: true })
    isSending = false
  }
  function onUpdate(update: Uint8Array, origin: unknown) {
    if (origin === doc) return
    unsent.push(update)
    void send().catch(() => {})
  }
  mine.on('update', onUpdate)
  doc.on('destroy', () => mine.off('update', onUpdate))
  void send().catch(() => {})

  return { ...opened, doc: mine, leave: () => close(opened) }
}

/** What this page wrote that `doc` doesn't have. What others wrote is theirs to send. */
function writtenOffline(doc: Y.Doc, author: number): Uint8Array {
  const known = Y.decodeStateVector(Y.encodeStateVector(mine))
  known.set(author, Y.getState(doc.store, author))
  return Y.encodeStateAsUpdate(mine, Y.encodeStateVector(known))
}
