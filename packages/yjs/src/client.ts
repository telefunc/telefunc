import { Abort, config, NetworkError } from 'telefunc/client'
import type { ClientReviverContext, ReviverType, TelefuncClientExtension } from 'telefunc/client'
import * as Y from 'yjs'
import { DOC_PREFIX, SERVER_FELL_BEHIND } from './contracts.js'
import type { DocContract } from './contracts.js'
import { keepLost, takeLost } from './lostDocs.js'
import { PageDoc } from './PageDoc.js'
import { PageEdits } from './PageEdits.js'
import { whileHeld } from './whileHeld.js'

const docReviver: ReviverType<DocContract, ClientReviverContext> = {
  prefix: DOC_PREFIX,
  revive({ channelId, roomId, name, update, edits, maxFrameBytes }, context) {
    const channel = context.createChannel({ channelId, maxFrameBytes })
    const opened = new PageDoc(roomId, name)
    let pageEdits = takeLost(opened.guid, edits)
    if (pageEdits) pageEdits.reconnect(channel, edits, update)
    else pageEdits = new PageEdits(opened, channel, edits)
    const { doc } = pageEdits
    Y.applyUpdate(doc, update, channel)
    doc._open(channel)
    doc.emit('sync', [true, doc])

    channel.listenBinary(
      whileHeld(pageEdits, (pageEdits, message) => {
        if (!pageEdits.doc._carets.receive(message)) pageEdits.receive(message)
      }),
    )
    channel.onClose(
      whileHeld(pageEdits, (pageEdits, err) => {
        const { doc } = pageEdits
        doc._carets.disconnected()
        if (err instanceof Abort && err.abortValue === SERVER_FELL_BEHIND) err = new NetworkError(err.abortValue, true)
        if (!err || err instanceof Abort) {
          doc.destroy()
          doc._close(err)
          return
        }
        keepLost(pageEdits)
        doc.emit('sync', [false, doc])
        doc._close(err)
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

config.extensions.push({
  name: '@telefunc/yjs',
  responseTypes: [docReviver],
} satisfies TelefuncClientExtension)
