export { blobReviver }

import type { BlobRequestContract, ServerReviverContext, ReviverType } from '../../types.js'
import { SERIALIZER_PREFIX_BLOB } from '../../../constants.js'
import { LazyBlob } from '../../LazyFile.js'
import { assertProtocol } from '../../../wire/protocolViolation.js'

const blobReviver: ReviverType<BlobRequestContract, ServerReviverContext> = {
  prefix: SERIALIZER_PREFIX_BLOB,
  revive: ({ index, size, type }, context) => {
    assertProtocol(typeof type === 'string', `blob ${index} metadata`)
    const stream = context.registerFile(index, size)
    const lazyBlob = new LazyBlob(size, type, stream)
    return { value: lazyBlob, close() {}, abort() {} }
  },
}
