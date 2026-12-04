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
 * Opens a channel of its own for a single producer, whose chunks `start()` pumps to the server, and returns the
 * channel's id as the metadata the request carries, with `close()` and `abort()` for the request's lifetime.
 */
function pumpClientProducerToChannel(createProducer: () => StreamingProducer, connection: ConnectionOptions) {
  // Its channel first: a connection with no room for it leaves the stream unread, for a call on another one.
  const channel = new ClientChannel({ channelId: randomUuid(), connection })
  return {
    ...channelLifetime(channel),
    start() {
      void pumpToChannel(channel, createProducer(), {
        errorPayload: () => NO_DETAIL,
        reconnectWindow: () => channel._connection.reconnectWindow(),
      })
    },
  }
}

// Out of the producer's scope: the GC registry holds `close()`, which would otherwise keep the app's stream alive.
function channelLifetime(channel: ClientChannel) {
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
