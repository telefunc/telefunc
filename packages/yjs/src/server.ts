import { config } from 'telefunc'
import type { ReplacerType, ServerReplacerContext, TelefuncServerExtension } from 'telefunc'
import type { TELEFUNC_SHIELDS } from 'telefunc/__internal'
import * as Y from 'yjs'
import { DOC_PREFIX } from './contracts.js'
import type { DocContract } from './contracts.js'
import { isReadOnly } from './readOnly.js'
import { ServerDoc } from './ServerDoc.js'

/** Tells the shield generator that a `Y.Doc` is sent as a whole: no function inside it reaches the page. */
declare module 'yjs' {
  interface Doc {
    readonly [TELEFUNC_SHIELDS]: {}
  }
}

/** Returns a doc as what this server's doc of its `guid` holds, which its page then stays in step with. */
const docReplacer: ReplacerType<DocContract, ServerReplacerContext> = {
  prefix: DOC_PREFIX,
  detect: (value): value is Y.Doc => value instanceof Y.Doc,
  replace(doc, context) {
    const channel = context.createChannel()
    const serverDoc = ServerDoc.of(doc)
    serverDoc.connect(channel, { readOnly: isReadOnly(doc) })
    const metadata: DocContract['metadata'] = {
      channelId: channel.id,
      guid: doc.guid,
      update: Y.encodeStateAsUpdate(serverDoc.doc),
    }
    if (context.maxFrameBytes) metadata.maxFrameBytes = context.maxFrameBytes
    return {
      metadata,
      async close() {
        await channel.close()
      },
      abort: (error) => channel.abort(error.abortValue),
    }
  },
}

config.extensions.push({
  name: '@telefunc/yjs',
  responseTypes: [docReplacer],
} satisfies TelefuncServerExtension)
