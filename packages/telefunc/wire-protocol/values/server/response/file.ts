export { fileReplacer }

import type { StreamingReplacerType, FileResponseContract, ServerReplacerContext } from '../../types.js'
import { SERIALIZER_PREFIX_FILE } from '../../../constants.js'
import { createStreamProducer } from '../../createStreamProducer.js'
import { isLazyFile } from '../../LazyFile.js'

const fileReplacer: StreamingReplacerType<FileResponseContract, ServerReplacerContext> = {
  prefix: SERIALIZER_PREFIX_FILE,
  // A File the call was passed is a `LazyFile`.
  detect: (value): value is File => value instanceof File || isLazyFile(value),
  replace: (value, context) => {
    const {
      metadata: streamMetadata,
      close,
      abort,
    } = context.sendStream(() => fileReplacer.createProducer(value), { eager: true })
    const metadata = {
      ...streamMetadata,
      name: value.name,
      type: value.type,
      lastModified: value.lastModified,
      ...(value.size >= 0 ? { size: value.size } : {}),
    }
    return { metadata, close, abort }
  },
  createProducer: (value) => createStreamProducer(value.stream() as ReadableStream<Uint8Array<ArrayBuffer>>),
}
