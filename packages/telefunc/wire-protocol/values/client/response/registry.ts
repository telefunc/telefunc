export { createStreamingReviver }

import type { Reviver } from '@brillout/json-serializer/parse'
import { asyncGeneratorReviver } from './asyncGenerator.js'
import { readableStreamReviver } from './readableStream.js'
import { fileReviver } from './file.js'
import { blobReviver } from './blob.js'
import { fileDownloadReviver } from './fileDownload.js'
import { blobDownloadReviver } from './blobDownload.js'
import { promiseReviver } from './promise.js'
import { broadcastReviver } from './broadcast.js'
import { channelReviver } from './channel.js'
import { functionReviver } from './function.js'
import type { ClientReviverContext, ReviverType, TypeContract } from '../../types.js'
import { assert, assertUsage } from '../../../../utils/assert.js'
import { isObject } from '../../../../utils/isObject.js'

const clientTypes = [
  asyncGeneratorReviver,
  readableStreamReviver,
  fileReviver,
  blobReviver,
  fileDownloadReviver,
  blobDownloadReviver,
  promiseReviver,
  broadcastReviver,
  channelReviver,
  functionReviver,
]

/** Creates a JSON-serializer reviver that delegates to type-specific plugins.
 *
 *  Duplicated references are deduplicated, mirroring createStreamingReplacer: the server emits
 *  one replacement string per value identity, so equal wire strings denote the same server-side
 *  value — the first occurrence revives (side effects run once), duplicates resolve to the
 *  already-revived object, and server-side `===` holds on the client too. */
function createStreamingReviver(
  context: ClientReviverContext,
  handOut: (revived: ReturnType<ReviverType['revive']> & { closeCall?: () => void }) => unknown,
  extensionTypes: ReviverType<TypeContract, ClientReviverContext>[],
) {
  const allTypes = [...clientTypes, ...extensionTypes]
  const revivedByWireString = new Map<string, unknown>()
  const reviver: Reviver = (_path, value, parser) => {
    if (revivedByWireString.has(value)) return { replacement: revivedByWireString.get(value) }
    for (const type of allTypes) {
      if (value.startsWith(type.prefix)) {
        const metadata = parser(value.slice(type.prefix.length))
        assert(isObject(metadata))
        const revived = type.revive(metadata as never, context)
        // Duplicates resolve to the exact object the first occurrence handed out.
        const handedOut = handOut(revived)
        revivedByWireString.set(value, handedOut)
        return { replacement: handedOut }
      }
    }
    // The serializer escapes a string the telefunction returned, so only
    // an extension writes this prefix.
    assertUsage(
      !value.startsWith('!Telefunc'),
      `The response holds a ${value.split(':')[0]} value, which no loaded extension revives: load the client entry ` +
        `of the package that sends it.`,
    )
    return undefined
  }
  return reviver
}
