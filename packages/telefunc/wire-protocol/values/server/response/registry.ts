export { createStreamingReplacer, createStreamingDetector }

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
import type { AbortError } from '../../../../shared/Abort.js'
import { assertUsage } from '../../../../utils/assert.js'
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

/** What the replacer tells whoever serializes, and asks it */
type Serialized = {
  contextFor(value: unknown): ServerReplacerContext
  onReplaced(replaced: {
    value: unknown
    close: () => Promise<void> | void
    abort: (abortError: AbortError) => void
  }): void
}

/** Creates a JSON-serializer replacer that delegates to type-specific plugins.
 *
 *  Duplicated references are deduplicated: `JSON.stringify` visits every occurrence of a shared
 *  reference, so without the cache each occurrence would run `replace()` again — minting another
 *  stub channel, another lifecycle registration, another wire subscription. Instead, duplicates
 *  re-emit the first occurrence's replacement verbatim (wire format unchanged), and the client's
 *  mirror cache (createStreamingReviver) revives equal wire strings to one object. */
function createStreamingReplacer(
  serialized: Serialized,
  extensionTypes: ReplacerType<TypeContract, ServerReplacerContext>[],
) {
  const types: ReplacerType<TypeContract, ServerReplacerContext>[] = [...serverTypes, ...extensionTypes]
  const replaced = new WeakMap<object, string>()
  const replacements = new Set<string>()
  return function replacer(_key: string, value: unknown, serializer: (v: unknown) => string) {
    for (const type of types) {
      if (!type.detect(value)) continue
      // Primitives have no reference identity — only objects and functions are deduplicated.
      const hasIdentity = isObjectOrFunction(value)
      if (hasIdentity) {
        const cached = replaced.get(value)
        if (cached !== undefined) return { replacement: cached, resolved: true }
      }
      const { metadata, close, abort } = type.replace(value, serialized.contextFor(value))
      serialized.onReplaced({ value, close, abort })
      const replacement = type.prefix + serializer(metadata)
      if (hasIdentity) {
        // The client treats equal wire strings as the same identity, so two distinct values
        // must never serialize identically — see the metadata contract on ReplacerType.
        assertUsage(
          !replacements.has(replacement),
          `Two distinct values serialize to the same wire representation (${type.prefix}…). replace() must return metadata that identifies the value uniquely within the payload — mint a fresh id per replace() call, the way every built-in type does.`,
        )
        replacements.add(replacement)
        replaced.set(value, replacement)
      }
      return { replacement, resolved: true }
    }
    return undefined
  }
}

/** Finds what only the result of a telefunction can hold: a channel, a stream, ... */
function createStreamingDetector(extensionTypes: ReplacerType<TypeContract, ServerReplacerContext>[]) {
  const types = [...serverTypes, ...extensionTypes]
  return (value: unknown): boolean => types.some((type) => type.detect(value))
}
