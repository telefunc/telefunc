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

    doc.on('update', (update, origin) => {
      if (origin !== channel && !channel.isClosed) void channel.sendBinary(updateMessage(update))
    })
    channel.listenBinary(
      whileHeld(doc, (doc, message) => {
        readMessage(doc, createDecoder(message), { origin: channel })
      }),
    )
    // How Yjs tells the page that nothing syncs the doc any longer
    channel.onClose(whileHeld(doc, (doc) => doc.destroy()))

    return {
      value: doc,
      // Yjs compares docs by identity, as in `new UndoManager(doc)`
      unwrapped: true,
      async close() {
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

    room.onPresence(whileHeld(awareness, showPresence))
    void sharePresence(awareness, room)
    const destroy = whileHeld(awareness, (awareness) => awareness.destroy())
    room.onClose(destroy)

    return {
      value: awareness,
      // Its doc holds the awareness itself, so a page that keeps only the doc stays online
      unwrapped: true,
      close: () => context.closeValue(room),
      abort: destroy,
      onEnd: (callback) => room.onClose(callback),
    }
  },
}

/** Calls `act` on `target` until the page dropped it, which a callback that held it would prevent. */
function whileHeld<T extends object, Args extends unknown[]>(target: T, act: (target: T, ...args: Args) => void) {
  const ref = new WeakRef(target)
  return (...args: Args) => {
    const held = ref.deref()
    if (held) act(held, ...args)
  }
}

/** Shows everyone in the room as online, and nobody else. */
function showPresence(awareness: Awareness, presence: readonly { state: AwarenessPresence }[]): void {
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

/** Joins the room, and keeps the page's own state there as its presence. */
async function sharePresence(awareness: Awareness, room: AwarenessRoom): Promise<void> {
  let me: Awaited<ReturnType<AwarenessRoom['join']>>
  try {
    me = await room.join()
  } catch {
    return // The room closed first, which `room.onClose` hears
  }
  const { clientID } = awareness
  const share = () => me.setPresence({ clientID, update: encodeAwarenessUpdate(awareness, [clientID]) })
  awareness.on('change', (_changes: unknown, origin: unknown) => {
    if (origin === 'local') share()
  })
  share()
}

config.extensions.push({
  name: '@telefunc/yjs',
  responseTypes: [awarenessReviver, docReviver],
} satisfies TelefuncClientExtension)
