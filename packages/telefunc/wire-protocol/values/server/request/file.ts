export { fileReviver }

import type { FileRequestContract, ServerReviverContext, ReviverType } from '../../types.js'
import { SERIALIZER_PREFIX_FILE } from '../../../constants.js'
import { LazyFile } from '../../LazyFile.js'
import { assertProtocol } from '../../../wire/protocolViolation.js'

const fileReviver: ReviverType<FileRequestContract, ServerReviverContext> = {
  prefix: SERIALIZER_PREFIX_FILE,
  revive: ({ index, size, type, name, lastModified }, context) => {
    assertProtocol(
      typeof type === 'string' && typeof name === 'string' && Number.isFinite(lastModified),
      `file ${index} metadata`,
    )
    const stream = context.registerFile(index, size)
    const lazyFile = new LazyFile(size, type, name, lastModified, stream)
    return { value: lazyFile, close() {}, abort() {} }
  },
}
