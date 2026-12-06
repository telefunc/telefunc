export { promiseReviver }

import type { ReviverType, PromiseContract, ClientReviverContext } from '../../types.js'
import { parse } from '@brillout/json-serializer/parse'
import { textDecoder } from '../../../wire/envelope.js'
import { SERIALIZER_PREFIX_PROMISE } from '../../../constants.js'

const promiseReviver: ReviverType<PromiseContract, ClientReviverContext> = {
  prefix: SERIALIZER_PREFIX_PROMISE,
  revive: (metadata, context) => {
    const { readNextChunk, cancel, abort, onEnd } = context.receiveStream(metadata)
    async function readPromise() {
      try {
        const chunk = await readNextChunk()
        if (!chunk) throw new Error('Stream ended before promise resolved')
        return parse(textDecoder.decode(chunk))
      } finally {
        void cancel()
      }
    }
    const promise = readPromise()
    // Suppress unhandled-rejection noise for multiplexed promises a caller never awaits.
    promise.catch(() => {})
    return {
      value: promise,
      close: cancel,
      abort,
      onEnd,
    }
  },
}
