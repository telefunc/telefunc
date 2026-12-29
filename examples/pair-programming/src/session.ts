export { openSession }
export type { Session }

import { createClient } from 'telefunc/client'
import '@telefunc/room/client'
import '@telefunc/yjs/client'
import '@telefunc/yjs/awareness'
import { nanoid } from 'nanoid'
import * as Y from 'yjs'
import { myRoom, rememberName, rememberRoom, savedName } from './visitor'
import type { Telefunctions } from './worker'

const api = createClient<Telefunctions>()
type Session = Awaited<ReturnType<typeof api.openRoom>>

/** The code as this page had it open last. */
let lastDoc: Session['doc'] | undefined
/** Makes the Yjs id that this page writes as. */
let authorKey: string

/** Joins the room. After a lost connection, the documents are the same ones again. */
async function openSession(): Promise<Session> {
  // A lost document comes back. Any other is a new one, and Yjs needs a new id for each.
  const isLost = lastDoc && !lastDoc.isDestroyed
  if (!isLost) authorKey = nanoid()
  const session = await api.openRoom({ roomId: myRoom(), authorKey, name: savedName() })
  const { room, me, doc } = session
  rememberRoom(room.id)
  rememberName(me.meta.name)

  // After a break, the new document gets what was written here meanwhile
  if (lastDoc && lastDoc !== doc) Y.applyUpdate(doc, Y.encodeStateAsUpdate(lastDoc))
  lastDoc = doc
  // The server lets this page show a caret under this id only
  doc.clientID = me.meta.author
  return session
}
