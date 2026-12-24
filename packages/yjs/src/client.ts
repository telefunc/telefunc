import type { ParticipantMeta, Room, RoomMeta } from '@telefunc/room'
import '@telefunc/room/client'
import { config } from 'telefunc/client'
import type { ClientReviverContext, ReviverType, TelefuncClientExtension } from 'telefunc/client'
import { Awareness, applyAwarenessUpdate, encodeAwarenessUpdate, removeAwarenessStates } from 'y-protocols/awareness'
import { createDecoder } from 'lib0/decoding'
import * as Y from 'yjs'
import { AWARENESS_PREFIX, DOC_PREFIX } from './contracts.js'
import type { AwarenessContract, AwarenessPresence, DocContract } from './contracts.js'
import { readMessage, updateMessage } from './syncMessages.js'

const docReviver: ReviverType<DocContract, ClientReviverContext> = {
  prefix: DOC_PREFIX,
  revive({ channelId, guid, update }, context) {
    const doc = new Y.Doc({ guid })
    const channel = context.createChannel({ channelId })
    Y.applyUpdate(doc, update, channel)

    const onUpdate = (update: Uint8Array, origin: unknown) => {
      if (origin !== channel) void channel.sendBinary(updateMessage(update))
    }
    doc.on('update', onUpdate)
    const docRef = new WeakRef(doc)
    channel.listenBinary((message) => {
      const doc = docRef.deref()
      if (doc) readMessage(doc, createDecoder(message), { origin: channel })
    })
    // How Yjs tells the page that nothing syncs the doc any longer
    channel.onClose(() => docRef.deref()?.destroy())

    return {
      value: doc,
      // Yjs compares docs by identity, as in `new UndoManager(doc)`
      unwrapped: true,
      async close() {
        docRef.deref()?.off('update', onUpdate)
        await channel.close()
      },
      abort: (error) => channel.abort(error.abortValue, error.message),
      onEnd: (callback) => channel.onClose(callback),
    }
  },
}

type AwarenessRoom = Room<RoomMeta, ParticipantMeta, unknown, AwarenessPresence>

const awarenessReviver: ReviverType<AwarenessContract<AwarenessRoom>, ClientReviverContext> = {
  prefix: AWARENESS_PREFIX,
  revive({ doc, state, room }, context) {
    const awareness = new Awareness(doc)
    awareness.setLocalState(state)
    // The room knows who is online, so nobody needs to repeat an unchanged state, nor times out for not doing so
    clearInterval(awareness._checkInterval)

    const awarenessRef = new WeakRef(awareness)
    room.onPresence((presence) => {
      const awareness = awarenessRef.deref()
      if (awareness) applyPresence(awareness, presence)
    })
    void shareLocalState(awarenessRef, room)
    room.onClose(() => awarenessRef.deref()?.destroy())

    return {
      value: awareness,
      unwrapped: true,
      close: () => context.closeValue(room),
      abort: () => awarenessRef.deref()?.destroy(),
      onEnd: (callback) => room.onClose(callback),
    }
  },
}

/** Shows everyone in the room as online, and nobody else. */
function applyPresence(awareness: Awareness, presence: readonly { state: AwarenessPresence }[]): void {
  const online = new Set([awareness.clientID])
  for (const { state } of presence) {
    online.add(state.clientID)
    applyAwarenessUpdate(awareness, state.update, 'room')
  }
  const offline = [...awareness.getStates().keys()].filter((id) => !online.has(id))
  removeAwarenessStates(awareness, offline, 'room')
  // Someone back after a lost connection has the same clock, which would otherwise be ignored as old
  for (const id of offline) awareness.meta.delete(id)
}

/** Joins the room, then shares the local state there and each change of it. */
async function shareLocalState(awarenessRef: WeakRef<Awareness>, room: AwarenessRoom): Promise<void> {
  let me: Awaited<ReturnType<AwarenessRoom['join']>>
  try {
    me = await room.join()
  } catch {
    return // The room closed first, which `room.onClose` hears
  }
  const awareness = awarenessRef.deref()
  if (!awareness) return
  const { clientID } = awareness
  const share = (awareness: Awareness) =>
    me.setPresence({ clientID, update: encodeAwarenessUpdate(awareness, [clientID]) })
  const onChange = (_changes: unknown, origin: unknown) => {
    const awareness = awarenessRef.deref()
    if (awareness && origin === 'local') share(awareness)
  }
  awareness.on('change', onChange)
  me.onLeave(() => awarenessRef.deref()?.off('change', onChange))
  share(awareness)
}

config.extensions.push({
  name: '@telefunc/yjs',
  responseTypes: [awarenessReviver, docReviver],
} satisfies TelefuncClientExtension)
