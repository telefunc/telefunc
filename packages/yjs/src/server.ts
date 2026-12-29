// The rooms of the docs, on Cloudflare
import '@telefunc/room/server'
import { config } from 'telefunc'
import type { ReplacerType, ServerReplacerContext, TelefuncServerExtension } from 'telefunc'
import * as Y from 'yjs'
import { HOME, PERMISSIONS, type Doc } from './server/Doc.js'
import type { DocPermissions } from './server/permissions.js'
import { ServerDoc } from './server/ServerDoc.js'
import { assertUsage } from './shared/assertUsage.js'
import { DOC_PREFIX } from './shared/contracts.js'
import type { DocContract, Edits } from './shared/contracts.js'

/** Returns a doc as what this server's copy of it holds, which its page then stays in step with. */
const docReplacer: ReplacerType<DocContract, ServerReplacerContext> = {
  prefix: DOC_PREFIX,
  detect: (value): value is Y.Doc => value instanceof Y.Doc,
  replace(doc, context) {
    assertUsage(isOpened(doc), 'Return a doc of `Doc.open()` of `@telefunc/yjs` instead of a `new Y.Doc()`')
    const home = doc[HOME]
    // Set, so that a later `Doc.allow()` can't change it
    doc[PERMISSIONS] ??= {}
    const permissions = doc[PERMISSIONS]
    const channel = context.createChannel()
    const metadata: DocContract['metadata'] = {
      channelId: channel.id,
      roomId: home.room.id,
      name: home.name,
      update: Y.encodeStateAsUpdate(doc),
      edits: editsOf(permissions),
      maxFrameBytes: context.maxFrameBytes,
    }
    if (doc.isDestroyed) {
      // It was closed since it was opened
      void channel.close()
    } else {
      const serverDoc = ServerDoc.of(home, doc)
      serverDoc.connect({ channel, page: context.page }, permissions)
      metadata.update = Y.encodeStateAsUpdate(serverDoc.doc)
      metadata.maxFrameBytes = Math.min(context.maxFrameBytes, serverDoc.maxEditBytes)
    }
    return {
      metadata,
      async close() {
        await channel.close()
      },
      abort: (error) => channel.abort(error.abortValue),
    }
  },
}

function isOpened(doc: Y.Doc): doc is Doc {
  return HOME in doc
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
