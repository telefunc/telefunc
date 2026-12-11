export { readableStreamType }

import type { ReadableStreamRequestContract } from '../../types.js'
import type { ChannelCarriedType } from './registry.js'
import { SERIALIZER_PREFIX_STREAM } from '../../../constants.js'
import { createStreamProducer } from '../../createStreamProducer.js'
import { assertUsage } from '../../../../utils/assert.js'
import { randomUuid } from '../../../../utils/randomUuid.js'

const readableStreamType: ChannelCarriedType<ReadableStreamRequestContract> = {
  prefix: SERIALIZER_PREFIX_STREAM,
  // React Native has no `ReadableStream`.
  detect: (value): value is ReadableStream<Uint8Array<ArrayBuffer>> =>
    typeof ReadableStream !== 'undefined' && value instanceof ReadableStream,
  claim(stream) {
    assertUsage(!stream.locked, 'A ReadableStream given to a telefunction must be unlocked: nothing else may read it.')
    const channelId = randomUuid()
    return {
      metadata: { channelId },
      open: ({ ClientChannel, pumpClientProducerToChannel }, connection) =>
        pumpClientProducerToChannel(
          () => createStreamProducer(stream, checkUploadChunk),
          new ClientChannel({ channelId, connection }),
        ),
    }
  },
}

function checkUploadChunk(chunk: unknown): void {
  try {
    assertUsage(chunk instanceof Uint8Array, 'Stream chunks given to a telefunction must be Uint8Array.')
  } catch (error) {
    // The upload fails as a failing stream does, whose error the app has: only the console tells it this one.
    console.error(error)
    throw error
  }
}
