// The storage of `Doc.open()` on Cloudflare
import '@telefunc/room/server'
import { config } from 'telefunc'
import type { ReplacerType, ServerReplacerContext, TelefuncServerExtension } from 'telefunc'
import * as Y from 'yjs'
import { settlePermissions, type DocPermissions } from './permissions.js'
import { DOC_PREFIX } from './contracts.js'
import type { DocContract, Edits } from './contracts.js'
import { ServerDoc } from './ServerDoc.js'

/** Returns a doc as what this server's doc of its `guid` holds, which its page then stays in step with. */
const docReplacer: ReplacerType<DocContract, ServerReplacerContext> = {
  prefix: DOC_PREFIX,
  detect: (value): value is Y.Doc => value instanceof Y.Doc,
  replace(doc, context) {
    const permissions = settlePermissions(doc)
    const channel = context.createChannel()
    const serverDoc = ServerDoc.of(doc)
    serverDoc.connect(channel, permissions)
    const metadata: DocContract['metadata'] = {
      channelId: channel.id,
      guid: doc.guid,
      update: Y.encodeStateAsUpdate(serverDoc.doc),
      edits: editsOf(permissions),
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

function editsOf({ edit }: DocPermissions): Edits {
  if (typeof edit === 'function') return 'asked'
  if (edit) return 'applied'
  return 'refused'
}

config.extensions.push({
  name: '@telefunc/yjs',
  responseTypes: [docReplacer],
} satisfies TelefuncServerExtension)
