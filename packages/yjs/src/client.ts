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
    channel.listenBinary((message) => void readMessage(doc, createDecoder(message), { origin: channel }))
    // How Yjs tells the page that nothing syncs the doc any longer
    channel.onClose(() => doc.destroy())

    return {
      value: doc,
      close: () => {
        doc.off('update', onUpdate)
        return channel.close().then(() => {})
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
    const { clientID } = awareness
    awareness.setLocalState(state)
    // The room knows who is online, so nobody needs to repeat an unchanged state, nor times out for not doing so
    clearInterval(awareness._checkInterval)

    room.onPresence((presence) => {
      const online = new Set([clientID])
      for (const { state } of presence) {
        online.add(state.clientID)
        applyAwarenessUpdate(awareness, state.update, room)
      }
      const offline = [...awareness.getStates().keys()].filter((id) => !online.has(id))
      removeAwarenessStates(awareness, offline, room)
      // Someone back after a lost connection has the same clock, which would otherwise be ignored as old
      for (const id of offline) awareness.meta.delete(id)
    })
    room.join().then(
      (me) => {
        const share = () => me.setPresence({ clientID, update: encodeAwarenessUpdate(awareness, [clientID]) })
        const onChange = (_changes: unknown, origin: unknown) => {
          if (origin === 'local') share()
        }
        awareness.on('change', onChange)
        me.onLeave(() => awareness.off('change', onChange))
        share()
      },
      // The room closed first, which `room.onClose` hears
      () => {},
    )
    room.onClose(() => awareness.destroy())

    return {
      value: awareness,
      close: () => context.closeValue(room),
      abort: () => awareness.destroy(),
      onEnd: (callback) => room.onClose(callback),
    }
  },
}

config.extensions.push({
  name: '@telefunc/yjs',
  responseTypes: [awarenessReviver, docReviver],
} satisfies TelefuncClientExtension)
