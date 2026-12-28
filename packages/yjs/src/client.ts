import { Abort, config } from 'telefunc/client'
import type { ClientReviverContext, ReviverType, TelefuncClientExtension } from 'telefunc/client'
import * as Y from 'yjs'
import { Doc } from './Doc.js'
import { DOC_PREFIX, SERVER_FELL_BEHIND } from './contracts.js'
import type { DocContract, Edits } from './contracts.js'
import { keepLost, takeLost } from './lostDocs.js'
import { PageEdits } from './PageEdits.js'
import { whileHeld } from './whileHeld.js'

type Channel = ReturnType<ClientReviverContext['createChannel']>

const docReviver: ReviverType<DocContract, ClientReviverContext> = {
  prefix: DOC_PREFIX,
  revive({ channelId, guid, update, edits, maxFrameBytes }, context) {
    const channel = context.createChannel({ channelId, maxFrameBytes })
    const lost = takeLost(guid, edits)
    const pageEdits = lost ?? new PageEdits(new Doc(guid), channel, edits)
    const { doc } = pageEdits
    let isSynced = true
    if (lost) isSynced = reconnect(lost, channel, edits, update)
    if (isSynced) {
      Y.applyUpdate(doc, update, channel)
      doc.emit('sync', [true, doc])
    }

    channel.listenBinary(whileHeld(pageEdits, (pageEdits, message) => pageEdits.receive(message)))
    channel.onClose(
      whileHeld(pageEdits, (pageEdits, err) => {
        const { doc } = pageEdits
        const hasEnded = !err || (err instanceof Abort && err.abortValue !== SERVER_FELL_BEHIND)
        if (hasEnded) {
          doc.destroy()
          return
        }
        keepLost(pageEdits)
        if (isSynced) doc.emit('sync', [false, doc])
      }),
    )
    const destroy = whileHeld(pageEdits, (pageEdits) => {
      // Else another call opened the doc again
      if (pageEdits.channel === channel) pageEdits.doc.destroy()
    })

    return {
      value: doc,
      // Yjs compares docs by identity, as in `new UndoManager(doc)`
      unwrapped: true,
      async close() {
        await channel.close()
        destroy()
      },
      abort: (error) => channel.abort(error.abortValue, error.message),
      onEnd: (callback) => channel.onClose(callback),
    }
  },
}

/** False where the server lacks more of the page's doc than one message can hold. The doc stays as it is, and the next
 *  call tries again. */
function reconnect(pageEdits: PageEdits, channel: Channel, edits: Edits, update: Uint8Array): boolean {
  try {
    pageEdits.reconnect(channel, edits, update)
    return true
  } catch (error) {
    console.error(error)
    channel.abort(SERVER_FELL_BEHIND)
    return false
  }
}

config.extensions.push({
  name: '@telefunc/yjs',
  responseTypes: [docReviver],
} satisfies TelefuncClientExtension)
