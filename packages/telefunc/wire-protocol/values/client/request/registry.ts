export { createRequestReplacer }

import type { ClientReplacerContext, ReplacerType, TypeContract } from '../../types.js'
import type { ValueLifetime } from '../../ownValue.js'
import { assertUsage } from '../../../../utils/assert.js'
import { fileReplacer } from './file.js'
import { blobReplacer } from './blob.js'
import { functionReplacer } from './function.js'
import { readableStreamReplacer } from './readableStream.js'

/** File before Blob — File extends Blob, so must be checked first.
 *  ReadableStream before Function — ReadableStream is an object with methods, not a function. */
const clientRequestTypes: ReplacerType<TypeContract, ClientReplacerContext>[] = [
  fileReplacer,
  blobReplacer,
  readableStreamReplacer,
  functionReplacer,
]

function createRequestReplacer(
  context: ClientReplacerContext,
  onReplaced: (replaced: { value: unknown } & ValueLifetime) => void,
  extensionTypes: ReplacerType<TypeContract, ClientReplacerContext>[],
) {
  const allTypes = [...clientRequestTypes, ...extensionTypes]
  let serializingMetadata = false
  const replacer = (_key: string, value: unknown, serializer: (v: unknown) => string) => {
    for (const type of allTypes) {
      if (!type.detect(value)) continue
      assertUsage(
        !serializingMetadata,
        `Request wire type ${type.prefix} cannot be nested inside another request type's metadata.`,
      )
      const { metadata, close, abort, onEnd } = type.replace(value, context)
      // Files and blobs travel in the request body and have nothing to close.
      if (type !== fileReplacer && type !== blobReplacer) onReplaced({ value, close, abort, onEnd })
      serializingMetadata = true
      try {
        return {
          replacement: type.prefix + serializer(metadata),
          resolved: true,
        }
      } finally {
        serializingMetadata = false
      }
    }
    return undefined
  }
  return replacer
}
