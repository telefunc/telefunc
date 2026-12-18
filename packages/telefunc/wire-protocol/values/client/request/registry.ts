export { createRequestReplacer, abortRequestValues }
export type { RequestValues, OpenedRequestValue, PendingRequestValue, ChannelReplacerType }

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

/** A value the call sends that ends by its `close()` and `abort()`. */
type OpenedRequestValue = { value: unknown } & Lifetime

/** A value the call sends that rides a channel, which `open()` opens once the page has the channels code. */
type PendingRequestValue = { value: unknown; open: OpenChannel }

type RequestValues = { opened: OpenedRequestValue[]; pending: PendingRequestValue[] }

type OpenChannel = (channels: typeof Channels, connection: ConnectionOptions) => Lifetime

/** The replacer of a built-in value that rides a channel: its metadata names the channel, which opens once the call
 *  has the channels code. */
type ChannelReplacerType<C extends TypeContract> = {
  prefix: string
  detect(value: unknown): value is C['value']
  replace(value: C['value']): { metadata: C['metadata']; open: OpenChannel }
}

/** ReadableStream before Function — ReadableStream is an object with methods, not a function. */
const channelRequestTypes: ChannelReplacerType<TypeContract>[] = [readableStreamReplacer, functionReplacer]

/** File before Blob — File extends Blob, so must be checked first. */
const immediateRequestTypes: ReplacerType<TypeContract, ClientReplacerContext>[] = [fileReplacer, blobReplacer]

function createRequestReplacer(
  context: ClientReplacerContext,
  requestValues: RequestValues,
  extensionTypes: ReplacerType<TypeContract, ClientReplacerContext>[],
) {
  const immediateTypes =
    extensionTypes.length > 0 ? [...immediateRequestTypes, ...extensionTypes] : immediateRequestTypes
  let serializingMetadata = false
  const serializeMetadata = (prefix: string, metadata: unknown, serializer: (v: unknown) => string) => {
    serializingMetadata = true
    try {
      return {
        replacement: prefix + serializer(metadata),
        resolved: true as const,
      }
    } finally {
      serializingMetadata = false
    }
  }
  const replacer = (_key: string, value: unknown, serializer: (v: unknown) => string) => {
    for (const type of channelRequestTypes) {
      if (!type.detect(value)) continue
      assertUsage(
        !serializingMetadata,
        `Request wire type ${type.prefix} cannot be nested inside another request type's metadata.`,
      )
      const { metadata, open } = type.replace(value)
      requestValues.pending.push({ value, open })
      return serializeMetadata(type.prefix, metadata, serializer)
    }
    for (const type of immediateTypes) {
      if (!type.detect(value)) continue
      assertUsage(
        !serializingMetadata,
        `Request wire type ${type.prefix} cannot be nested inside another request type's metadata.`,
      )
      const { metadata, close, abort } = type.replace(value, context)
      requestValues.opened.push({ value, close, abort })
      return serializeMetadata(type.prefix, metadata, serializer)
    }
    return undefined
  }
  return replacer
}

/** Aborts the values a call opened before it failed: one that fails to abort mustn't keep the next open or replace the
 *  call's error. */
function abortRequestValues(opened: OpenedRequestValue[], abortError: AbortError): void {
  for (const { abort } of opened) void abortBestEffort(abort, abortError)
}

async function abortBestEffort(abort: Lifetime['abort'], abortError: AbortError): Promise<void> {
  try {
    await abort(abortError)
  } catch {}
}
