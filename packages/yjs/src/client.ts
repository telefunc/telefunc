import { Abort, config, NetworkError } from 'telefunc/client'
import type { ClientReviverContext, ReviverType, TelefuncClientExtension } from 'telefunc/client'
import * as Y from 'yjs'
import { keepLost, takeLost } from './page/lostDocs.js'
import { PageDoc } from './page/PageDoc.js'
import { PageEdits } from './page/PageEdits.js'
import { DOC_PREFIX, SERVER_FELL_BEHIND } from './shared/contracts.js'
import type { DocContract } from './shared/contracts.js'
import { whileHeld } from './shared/whileHeld.js'

const docReviver: ReviverType<DocContract, ClientReviverContext> = {
  prefix: DOC_PREFIX,
  revive({ channelId, roomId, guid, update, edits, maxFrameBytes }, context) {
    const channel = context.createChannel({ channelId, maxFrameBytes })
    let isClosedByPage = false
    const disconnect = async () => {
      isClosedByPage = true
      await channel.close()
    }
    const lost = takeLost(guid, edits)
    const pageEdits = lost ?? new PageEdits(new PageDoc(roomId, guid), channel, edits)
    const { doc } = pageEdits
    if (!lost || lost.reconnect(channel, edits, update)) {
      Y.applyUpdate(doc, update, channel)
      doc._open(channel, disconnect)
    } else {
      channel.abort(SERVER_FELL_BEHIND)
    }

    channel.listenBinary(
      whileHeld(pageEdits, (pageEdits, message) => {
        if (!pageEdits.doc._carets.receive(message)) pageEdits.receive(message)
      }),
    )
    channel.onClose(
      whileHeld(pageEdits, (pageEdits, err) => {
        if (isClosedByPage) err = null
        connectionEnded(pageEdits, err)
      }),
    )
    const destroy = whileHeld(doc, (doc) => doc.destroy())

    return {
      value: doc,
      // Yjs compares docs by identity, as in `new UndoManager(doc)`
      unwrapped: true,
      async close() {
        // Its connection was lost: no call opens it again
        if (channel.isClosed) destroy()
        await disconnect()
      },
      abort: (error) => channel.abort(error.abortValue, error.message),
      onEnd: (callback) => channel.onClose(callback),
    }
  },
}

/** For good after a `close()` or an `Abort`, else until a telefunction returns the doc again. */
function connectionEnded(pageEdits: PageEdits, err: Error | null): void {
  const { doc } = pageEdits
  if (err instanceof Abort && err.abortValue === SERVER_FELL_BEHIND) err = new NetworkError(SERVER_FELL_BEHIND, true)
  if (!err || err instanceof Abort) {
    doc._close(err)
    return
  }
  keepLost(pageEdits)
  // Else it didn't open: its edits are too large to send
  if (!doc.isClosed) doc._lose(err)
}

config.extensions.push({
  name: '@telefunc/yjs',
  responseTypes: [docReviver],
} satisfies TelefuncClientExtension)
