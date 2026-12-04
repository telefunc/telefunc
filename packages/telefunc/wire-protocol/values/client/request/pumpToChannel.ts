export { pumpClientProducerToChannel }

import { textEncoder } from '../../../wire/envelope.js'
import { ClientChannel, type ConnectionOptions } from '../../../channel/client/ClientChannel.js'
import type { StreamingProducer } from '../../types.js'
import { randomUuid } from '../../../../utils/randomUuid.js'
import { pumpToChannel } from '../../sendChunks.js'

/** What a failed source tells the server: its stream errors rather than ends as complete, and no detail of the page's
 *  error crosses. */
const NO_DETAIL = textEncoder.encode('{}')

/**
 * Pumps a single producer's chunks to the server through a channel of its own, and returns the channel's id as the
 * metadata the request carries, with `close()` and `abort()` for the request's lifetime.
 */
function pumpClientProducerToChannel(createProducer: () => StreamingProducer, connection: ConnectionOptions) {
  // Its reader first: a stream that can't be read opens no channel.
  const producer = createProducer()
  const channel = new ClientChannel({ channelId: randomUuid(), connection })
  void pumpToChannel(channel, producer, {
    errorPayload: () => NO_DETAIL,
    reconnectWindow: () => channel._connection.reconnectWindow(),
  })
  return {
    metadata: { channelId: channel.id },
    async close() {
      await channel.close()
    },
    abort() {
      channel.abort()
    },
  }
}
