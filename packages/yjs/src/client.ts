import { config } from 'telefunc/client'
import type { ClientReviverContext, ReviverType, TelefuncClientExtension } from 'telefunc/client'
import { createDecoder } from 'lib0/decoding'
import * as Y from 'yjs'
import { DOC_PREFIX } from './contracts.js'
import type { DocContract } from './contracts.js'
import { readMessage, updateMessage } from './syncMessages.js'
import { whileHeld } from './whileHeld.js'

const docReviver: ReviverType<DocContract, ClientReviverContext> = {
  prefix: DOC_PREFIX,
  revive({ channelId, guid, update, maxFrameBytes }, context) {
    const doc = new Y.Doc({ guid })
    const channel = context.createChannel({ channelId, maxFrameBytes })
    Y.applyUpdate(doc, update, channel)

    doc.on('update', (update, origin) => {
      if (origin === channel || channel.isClosed) return
      try {
        void channel.sendBinary(updateMessage(update))
      } catch (err) {
        // Too large to send: the page's later edits build on this one, so none would arrive
        channel.abort()
        throw err
      }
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

config.extensions.push({
  name: '@telefunc/yjs',
  responseTypes: [docReviver],
} satisfies TelefuncClientExtension)
