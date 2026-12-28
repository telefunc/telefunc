import { config } from 'telefunc/client'
import type { ClientReviverContext, ReviverType, TelefuncClientExtension } from 'telefunc/client'
import * as Y from 'yjs'
import { Doc } from './Doc.js'
import { DOC_PREFIX } from './contracts.js'
import type { DocContract } from './contracts.js'
import { PageEdits } from './PageEdits.js'
import { whileHeld } from './whileHeld.js'

const docReviver: ReviverType<DocContract, ClientReviverContext> = {
  prefix: DOC_PREFIX,
  revive({ channelId, guid, update, edits, maxFrameBytes }, context) {
    const doc = new Doc(guid)
    const channel = context.createChannel({ channelId, maxFrameBytes })
    Y.applyUpdate(doc, update, channel)

    const pageEdits = new PageEdits(doc, channel, edits)
    channel.listenBinary(whileHeld(pageEdits, (pageEdits, message) => pageEdits.receive(message)))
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
