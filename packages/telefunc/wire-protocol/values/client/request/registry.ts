export { createRequestReplacer }
export type { RequestValue, ChannelReplacerType }

import type { ClientReplacerContext, ReplacerType, TypeContract } from '../../types.js'
import type { AbortError } from '../../../../shared/Abort.js'
import { assertUsage } from '../../../../utils/assert.js'
import type { ConnectionOptions } from '../../../channel/client/ClientChannel.js'
import type * as Channels from '../channels.js'
import { fileReplacer } from './file.js'
import { blobReplacer } from './blob.js'
import { functionReplacer } from './function.js'
import { readableStreamReplacer } from './readableStream.js'

type Lifetime = { close: () => Promise<void> | void; abort: (abortError: AbortError) => void }

/** A value the call sends: one that ends by its `close()` and `abort()`, or one that rides a channel, which `open()`
 *  opens once the page has the channels code. */
type RequestValue = { value: unknown } & Handles

/** What a replacer returns beside the metadata. */
type Handles =
  | { close: Lifetime['close']; abort: Lifetime['abort']; open?: undefined }
  | { open: OpenChannel; close?: undefined; abort?: undefined }

type OpenChannel = (channels: typeof Channels, connection: ConnectionOptions) => Lifetime

/** The replacer of a built-in value that rides a channel: its metadata names the channel, which opens once the call
 *  has the channels code. */
type ChannelReplacerType<C extends TypeContract> = {
  prefix: string
  detect(value: unknown): value is C['value']
  replace(value: C['value']): { metadata: C['metadata']; open: OpenChannel }
}

/** File before Blob — File extends Blob, so must be checked first.
 *  ReadableStream before Function — ReadableStream is an object with methods, not a function. */
const clientRequestTypes: (ReplacerType<TypeContract, ClientReplacerContext> | ChannelReplacerType<TypeContract>)[] = [
  fileReplacer,
  blobReplacer,
  readableStreamReplacer,
  functionReplacer,
]

function createRequestReplacer(
  context: ClientReplacerContext,
  onReplaced: (requestValue: RequestValue) => void,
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
      const replaced: { metadata: unknown } & Handles = type.replace(value, context)
      // Read by name: an extension's `close()` and `abort()` may be methods of a class.
      onReplaced(
        replaced.open ? { value, open: replaced.open } : { value, close: replaced.close, abort: replaced.abort },
      )
      serializingMetadata = true
      try {
        return {
          replacement: type.prefix + serializer(replaced.metadata),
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
