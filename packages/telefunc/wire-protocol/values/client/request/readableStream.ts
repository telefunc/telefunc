export { readableStreamType }

import type { ReadableStreamRequestContract } from '../../types.js'
import type { ChannelCarriedType } from './registry.js'
import { SERIALIZER_PREFIX_STREAM } from '../../../constants.js'
import { createStreamProducer } from '../../createStreamProducer.js'
import { assertUsage } from '../../../../utils/assert.js'
import { randomUuid } from '../../../../utils/randomUuid.js'

const readableStreamType: ChannelCarriedType<ReadableStreamRequestContract> = {
  prefix: SERIALIZER_PREFIX_STREAM,
  detect: (value) => value instanceof ReadableStream,
  claim(stream) {
    // The call takes the stream's reader now, before its channel opens: the app can't read what it passed.
    assertUsage(!stream.locked, 'A ReadableStream given to a telefunction must be unlocked: nothing else may read it.')
    const producer = createStreamProducer(stream, (chunk) => {
      try {
        assertUsage(chunk instanceof Uint8Array, 'Stream chunks given to a telefunction must be Uint8Array.')
      } catch (error) {
        // The upload fails as a failing stream does, whose error the app has: only the console tells it this one.
        console.error(error)
        throw error
      }
    })
    const channelId = randomUuid()
    return {
      metadata: { channelId },
      open: ({ ClientChannel, pumpClientProducerToChannel }, connection) =>
        pumpClientProducerToChannel(() => producer, new ClientChannel({ channelId, connection })),
      release: (reason) => producer.cancel(reason),
    }
  },
}
