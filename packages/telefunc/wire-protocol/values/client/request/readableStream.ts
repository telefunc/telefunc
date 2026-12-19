export { readableStreamReplacer }

import type { ClientReplacerContext, StreamingReplacerType, ReadableStreamRequestContract } from '../../types.js'
import { SERIALIZER_PREFIX_STREAM } from '../../../constants.js'
import { createStreamProducer } from '../../createStreamProducer.js'
import { assertUsage } from '../../../../utils/assert.js'

const readableStreamReplacer: StreamingReplacerType<ReadableStreamRequestContract, ClientReplacerContext> = {
  prefix: SERIALIZER_PREFIX_STREAM,
  // React Native has no `ReadableStream`.
  detect: (value): value is ReadableStream<Uint8Array<ArrayBuffer>> =>
    typeof ReadableStream !== 'undefined' && value instanceof ReadableStream,
  replace: (value, context) => {
    // Before its channel opens: a stream that can't be read opens none.
    assertUsage(!value.locked, 'A ReadableStream given to a telefunction must be unlocked: nothing else may read it.')
    const { metadata, close, abort } = context.sendStream(() => readableStreamReplacer.createProducer(value))
    return { metadata, close, abort }
  },
  createProducer: (value) =>
    createStreamProducer(value, (chunk) => {
      try {
        assertUsage(chunk instanceof Uint8Array, 'Stream chunks given to a telefunction must be Uint8Array.')
      } catch (error) {
        // The upload fails as a failing stream does, whose error the app has: only the console tells it this one.
        console.error(error)
        throw error
      }
    }),
}
