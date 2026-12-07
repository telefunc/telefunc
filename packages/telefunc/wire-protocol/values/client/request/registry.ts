export { createRequestReplacer }
export type { ReplacedValue }

import type { ClientReplacerContext, ReplacerType, TypeContract } from '../../types.js'
import type { AbortError } from '../../../../shared/Abort.js'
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

type ReplacedValue = {
  value: unknown
  close: () => Promise<void> | void
  abort: (abortError: AbortError) => void
  onEnd?: (callback: () => void) => void
}

function createRequestReplacer(
  context: ClientReplacerContext,
  onReplaced: (replaced: ReplacedValue) => void,
  extensionTypes: ReplacerType<TypeContract, ClientReplacerContext>[],
) {
  const allTypes = [...clientRequestTypes, ...extensionTypes]
  const replacer = (_key: string, value: unknown, serializer: (v: unknown) => string) => {
    for (const type of allTypes) {
      if (type.detect(value)) {
        const { metadata, close, abort, onEnd } = type.replace(value, context)
        onReplaced({ value, close, abort, onEnd })
        return {
          replacement: type.prefix + serializer(metadata),
          resolved: true,
        }
      }
    }
    return undefined
  }
  return replacer
}
