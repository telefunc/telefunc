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
import { SERIALIZER_PREFIX_REPEATED } from '../../../constants.js'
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
 *  Each further occurrence of a value names the first by its place in the order values are revived
 *  (createStreamingReplacer), and resolves to the already-revived object: side effects run once, and server-side
 *  `===` holds on the client too. */
function createStreamingReviver(
  context: ClientReviverContext,
  handOut: (revived: ReturnType<ReviverType['revive']> & { closeCall?: () => void }) => unknown,
  extensionTypes: ReviverType<TypeContract, ClientReviverContext>[],
) {
  const allTypes = [...clientTypes, ...extensionTypes]
  const handedOut: unknown[] = []
  const reviver: Reviver = (_path, value, parser) => {
    if (value.startsWith(SERIALIZER_PREFIX_REPEATED)) {
      return { replacement: handedOut[Number(value.slice(SERIALIZER_PREFIX_REPEATED.length))] }
    }
    for (const type of allTypes) {
      if (value.startsWith(type.prefix)) {
        const metadata = parser(value.slice(type.prefix.length))
        assert(isObject(metadata))
        const revived = type.revive(metadata as never, context)
        const replacement = handOut(revived)
        handedOut.push(replacement)
        return { replacement }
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
