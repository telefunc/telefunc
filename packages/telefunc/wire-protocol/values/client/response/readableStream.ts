export { readableStreamReviver }

import type { ReviverType, ReadableStreamContract, ClientReviverContext } from '../../types.js'
import { SERIALIZER_PREFIX_STREAM } from '../../../constants.js'

const readableStreamReviver: ReviverType<ReadableStreamContract, ClientReviverContext> = {
  prefix: SERIALIZER_PREFIX_STREAM,
  revive: (metadata, context) => {
    const { stream, cancel, abort, onEnd } = context.receiveStream(metadata)
    return {
      value: stream({ cancelBehavior: 'close' }),
      // Chrome's `new Response()` and `fetch()` take a stream, and not a wrapper around one
      unwrapped: true,
      close: cancel,
      onEnd,
      abort,
    }
  },
}
