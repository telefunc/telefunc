import { Room } from '@telefunc/room'
import { config } from 'telefunc'
import type { ReplacerType, ServerReplacerContext, TelefuncServerExtension } from 'telefunc'
import { Awareness } from 'y-protocols/awareness'
import * as Y from 'yjs'
import { AWARENESS_PREFIX, DOC_PREFIX } from './contracts.js'
import type { AwarenessContract, DocContract } from './contracts.js'
import { isReadOnly } from './readOnly.js'
import { ServerDoc } from './ServerDoc.js'

/** Returns a doc as what this server's doc of its `guid` holds, which its page then stays in step with. */
const docReplacer: ReplacerType<DocContract, ServerReplacerContext> = {
  prefix: DOC_PREFIX,
  detect: (value): value is Y.Doc => value instanceof Y.Doc,
  replace(doc, context) {
    const channel = context.createChannel()
    const serverDoc = ServerDoc.of(doc)
    serverDoc.connect(channel, { readOnly: isReadOnly(doc) })
    return {
      metadata: { channelId: channel.id, guid: doc.guid, update: Y.encodeStateAsUpdate(serverDoc.doc) },
      async close() {
        await channel.close()
      },
      abort: (error) => channel.abort(error.abortValue),
    }
  },
}

/** Returns an awareness as its doc, its state and the doc's Room, whose presence carries everyone's state. */
const awarenessReplacer: ReplacerType<AwarenessContract<ReturnType<typeof Room.open>>, ServerReplacerContext> = {
  prefix: AWARENESS_PREFIX,
  detect: (value): value is Awareness => value instanceof Awareness,
  replace(awareness) {
    const room = Room.open(`yjs:${awareness.doc.guid}`)
    // The telefunction that returned the awareness decided who gets in
    Room.guard(room, { anyoneCanJoin: true })
    const state = awareness.getLocalState()
    // The browser has an awareness of its own: this one would only keep its timer running
    awareness.destroy()
    return {
      metadata: { doc: awareness.doc, state, room },
      close() {},
      abort() {},
    }
  },
}

config.extensions.push({
  name: '@telefunc/yjs',
  responseTypes: [awarenessReplacer, docReplacer],
} satisfies TelefuncServerExtension)
