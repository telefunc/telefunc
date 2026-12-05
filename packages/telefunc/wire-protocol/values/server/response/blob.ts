export { blobReplacer }

import type { StreamingReplacerType, BlobResponseContract, ServerReplacerContext } from '../../types.js'
import { SERIALIZER_PREFIX_BLOB } from '../../../constants.js'
import { createStreamProducer } from '../../createStreamProducer.js'
import { isLazyBlob } from '../../LazyFile.js'

const blobReplacer: StreamingReplacerType<BlobResponseContract, ServerReplacerContext> = {
  prefix: SERIALIZER_PREFIX_BLOB,
  // A Blob the call was passed, and a slice of one, carries the `LazyBlob` brand.
  detect: (value): value is Blob => value instanceof Blob || isLazyBlob(value),
  replace: (value, context) => {
    const {
      metadata: streamMetadata,
      close,
      abort,
    } = context.sendStream(() => blobReplacer.createProducer(value), { eager: true })
    const metadata = {
      ...streamMetadata,
      type: value.type,
      ...(value.size >= 0 ? { size: value.size } : {}),
    }
    return { metadata, close, abort }
  },
  createProducer: (value) => createStreamProducer(value.stream() as ReadableStream<Uint8Array<ArrayBuffer>>),
}
