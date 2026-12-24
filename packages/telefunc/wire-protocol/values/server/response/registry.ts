export { createStreamingReplacer }

import { asyncGeneratorReplacer } from './asyncGenerator.js'
import { readableStreamReplacer } from './readableStream.js'
import { fileReplacer } from './file.js'
import { blobReplacer } from './blob.js'
import { fileDownloadReplacer } from './fileDownload.js'
import { blobDownloadReplacer } from './blobDownload.js'
import { promiseReplacer } from './promise.js'
import { broadcastReplacer } from './broadcast.js'
import { channelReplacer } from './channel.js'
import { functionReplacer } from './function.js'
import type { ServerReplacerContext, ReplacerType, TypeContract } from '../../types.js'
import { SERIALIZER_PREFIX_REPEATED } from '../../../constants.js'
import type { AbortError } from '../../../../shared/Abort.js'
import { isObjectOrFunction } from '../../../../utils/isObjectOrFunction.js'
import { assertIsNotBrowser } from '../../../../utils/assertIsNotBrowser.js'
assertIsNotBrowser()

// Order: fileDownload/blobDownload before file/blob (brand-checked vs instanceof);
// file before blob (File extends Blob).
const serverTypes = [
  asyncGeneratorReplacer,
  readableStreamReplacer,
  fileDownloadReplacer,
  blobDownloadReplacer,
  fileReplacer,
  blobReplacer,
  promiseReplacer,
  broadcastReplacer,
  channelReplacer,
  functionReplacer,
]

/** Creates a JSON-serializer replacer that delegates to type-specific plugins.
 *  The caller provides `getContext(value)` which returns a per-value ServerReplacerContext —
 *  the registry has no shield logic, it just iterates types and forwards the context.
 *
 *  A value is replaced once: `JSON.stringify` visits every occurrence of a shared reference, and running
 *  `replace()` again would mint another stub channel, another lifecycle registration, another wire subscription.
 *  Each further occurrence names the first by its place in the order values were replaced, which is the order the
 *  client revives them in (createStreamingReviver). */
function createStreamingReplacer(
  getContext: (value: unknown) => ServerReplacerContext,
  onReplaced: (replaced: {
    value: unknown
    close: () => Promise<void> | void
    abort: (abortError: AbortError) => void
  }) => void,
  extensionTypes: ReplacerType<TypeContract, ServerReplacerContext>[],
) {
  const allTypes = [...serverTypes, ...extensionTypes]
  const places = new WeakMap<object, number>()
  let replacedCount = 0
  const replacer = (_key: string, value: unknown, serializer: (v: unknown) => string) => {
    for (const type of allTypes) {
      if (!type.detect(value)) continue
      // Primitives have no reference identity — only objects and functions are deduplicated.
      const hasIdentity = isObjectOrFunction(value)
      if (hasIdentity) {
        const place = places.get(value)
        if (place !== undefined) return { replacement: `${SERIALIZER_PREFIX_REPEATED}${place}`, resolved: true }
      }
      const { metadata, close, abort } = type.replace(value as never, getContext(value))
      onReplaced({ value, close, abort })
      const replacement = type.prefix + serializer(metadata)
      // The values its metadata holds were replaced before it
      if (hasIdentity) places.set(value, replacedCount)
      replacedCount++
      return { replacement, resolved: true }
    }
    return undefined
  }
  return replacer
}
