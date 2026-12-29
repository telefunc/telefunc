import { Abort, config, NetworkError } from 'telefunc/client'
import type { ClientReviverContext, ReviverType, TelefuncClientExtension } from 'telefunc/client'
import * as Y from 'yjs'
import { DOC_PREFIX, SERVER_FELL_BEHIND } from './shared/contracts.js'
import type { DocContract } from './shared/contracts.js'
import { keepLost, takeLost } from './page/lostDocs.js'
import { PageDoc } from './page/PageDoc.js'
import { PageEdits } from './page/PageEdits.js'
import { whileHeld } from './shared/whileHeld.js'

const docReviver: ReviverType<DocContract, ClientReviverContext> = {
  prefix: DOC_PREFIX,
  revive({ channelId, roomId, name, update, edits, maxFrameBytes }, context) {
    const channel = context.createChannel({ channelId, maxFrameBytes })
    const opened = new PageDoc(roomId, name)
    const lost = takeLost(opened.guid, edits)
    const pageEdits = lost ?? new PageEdits(opened, channel, edits)
    const { doc } = pageEdits
    const isSynced = !lost || lost.reconnect(channel, edits, update)
    if (isSynced) {
      Y.applyUpdate(doc, update, channel)
      doc._open(channel)
      doc.emit('sync', [true, doc])
    } else {
      channel.abort(SERVER_FELL_BEHIND)
    }

    channel.listenBinary(
      whileHeld(pageEdits, (pageEdits, message) => {
        if (!pageEdits.doc._carets.receive(message)) pageEdits.receive(message)
      }),
    )
    let isClosedByPage = false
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
        isClosedByPage = true
        // Its connection was lost: no call opens it again
        if (channel.isClosed) destroy()
        await channel.close()
      },
      abort: (error) => channel.abort(error.abortValue, error.message),
      onEnd: (callback) => channel.onClose(callback),
    }
  },
}

/** For good where `err` is `null` or an `Abort`, else until a telefunction returns the doc again. */
function connectionEnded(pageEdits: PageEdits, err: Error | null): void {
  const { doc } = pageEdits
  doc._carets.disconnected()
  const isLost = err !== null && !(err instanceof Abort && err.abortValue !== SERVER_FELL_BEHIND)
  if (!isLost) {
    doc.destroy()
    doc._close(err)
    return
  }
  keepLost(pageEdits)
  // It didn't open: its edits are too large to send
  if (doc.isClosed) return
  doc.emit('sync', [false, doc])
  if (err instanceof Abort) err = new NetworkError(SERVER_FELL_BEHIND, true)
  doc._close(err)
}

config.extensions.push({
  name: '@telefunc/yjs',
  responseTypes: [docReviver],
} satisfies TelefuncClientExtension)
