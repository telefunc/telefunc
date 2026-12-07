export { blobReplacer }

import type { BlobRequestContract, ClientReplacerContext, ReplacerType } from '../../types.js'
import { SERIALIZER_PREFIX_BLOB } from '../../../constants.js'

import { noop } from '../../../../utils/noop.js'

const blobReplacer: ReplacerType<BlobRequestContract, ClientReplacerContext> = {
  prefix: SERIALIZER_PREFIX_BLOB,
  detect: (value: unknown): value is Blob => typeof Blob !== 'undefined' && value instanceof Blob,
  replace: (value, context) => {
    const index = context.registerFile(value)
    return {
      metadata: { index, size: value.size, type: value.type },
      // Blobs are fully consumed during request parsing — no ongoing resource to clean up.
      close: noop,
      abort: noop,
      onEnd: (end) => end(),
    }
  },
}
