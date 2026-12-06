export { readableStreamReviver }

import type { ReviverType, ReadableStreamContract, ClientReviverContext } from '../../types.js'
import { SERIALIZER_PREFIX_STREAM } from '../../../constants.js'

const readableStreamReviver: ReviverType<ReadableStreamContract, ClientReviverContext> = {
  prefix: SERIALIZER_PREFIX_STREAM,
  revive: (metadata, context) => {
    const { stream, cancel, abort, onEnd } = context.receiveStream(metadata)
    return {
      value: stream({ cancelBehavior: 'close' }),
      close: cancel,
      abort,
      onEnd,
    }
  },
}
