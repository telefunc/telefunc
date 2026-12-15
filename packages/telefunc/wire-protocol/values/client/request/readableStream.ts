export { readableStreamReplacer }

import type { ReadableStreamRequestContract, StreamingProducer } from '../../types.js'
import type { ChannelReplacerType } from './registry.js'
import { SERIALIZER_PREFIX_STREAM } from '../../../constants.js'
import { createStreamProducer } from '../../createStreamProducer.js'
import { assertUsage } from '../../../../utils/assert.js'
import { randomUuid } from '../../../../utils/randomUuid.js'

const readableStreamReplacer: ChannelReplacerType<ReadableStreamRequestContract> = {
  prefix: SERIALIZER_PREFIX_STREAM,
  // React Native has no `ReadableStream`.
  detect: (value): value is ReadableStream<Uint8Array<ArrayBuffer>> =>
    typeof ReadableStream !== 'undefined' && value instanceof ReadableStream,
  replace: (value) => {
    // Before its channel opens: a stream that can't be read opens none.
    assertUsage(!value.locked, 'A ReadableStream given to a telefunction must be unlocked: nothing else may read it.')
    const channelId = randomUuid()
    return {
      metadata: { channelId },
      open: (channels, connection) =>
        channels.pumpClientProducerToChannel(() => createProducer(value), { channelId, connection }),
    }
  },
}

function createProducer(value: ReadableStream<Uint8Array<ArrayBuffer>>): StreamingProducer {
  return createStreamProducer(value, (chunk) => {
    try {
      assertUsage(chunk instanceof Uint8Array, 'Stream chunks given to a telefunction must be Uint8Array.')
    } catch (error) {
      // The upload fails as a failing stream does, whose error the app has: only the console tells it this one.
      console.error(error)
      throw error
    }
  })
}
