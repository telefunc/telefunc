export { pumpClientProducerToChannel }

import { textEncoder } from '../../../wire/envelope.js'
import { ClientChannel, type ConnectionOptions } from '../../../channel/client/ClientChannel.js'
import type { StreamingProducer } from '../../types.js'
import { pumpToChannel } from '../../sendChunks.js'
import { channelLifetime } from './channelLifetime.js'

const NO_DETAIL = textEncoder.encode('{}')

/** Opens the ClientChannel `channelId` for a producer, pumps its chunks to the server, and returns its metadata and
 *  lifetime handles. */
function pumpClientProducerToChannel(
  createProducer: () => StreamingProducer,
  { channelId, connection }: { channelId: string; connection: ConnectionOptions },
) {
  // Open the channel first so a full connection rejects before locking the stream.
  const channel = new ClientChannel({ channelId, connection })
  let producer: StreamingProducer
  try {
    producer = createProducer()
  } catch (err) {
    channel.abort()
    throw err
  }
  void pumpToChannel(channel, producer, {
    errorPayload: () => NO_DETAIL,
    reconnectWindow: () => channel._connection.reconnectWindow(),
  })
  return channelLifetime(channel)
}
