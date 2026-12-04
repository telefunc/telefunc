export { pumpClientProducerToChannel }

import { textEncoder } from '../../../wire/envelope.js'
import { ClientChannel, type ConnectionOptions } from '../../../channel/client/ClientChannel.js'
import type { StreamingProducer } from '../../types.js'
import { randomUuid } from '../../../../utils/randomUuid.js'
import { pumpToChannel } from '../../sendChunks.js'
import { channelLifetime } from './channelLifetime.js'

const NO_DETAIL = textEncoder.encode('{}')

/** Opens a ClientChannel for a producer, pumps its chunks to the server, and returns its metadata and lifetime handles,
 *  with `unsend()` for a call that won't be sent. */
function pumpClientProducerToChannel(createProducer: () => StreamingProducer, connection: ConnectionOptions) {
  // Open the channel first so a full connection rejects before locking the stream.
  const channel = new ClientChannel({ channelId: randomUuid(), connection })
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
  return {
    ...channelLifetime(channel),
    /** Before its channel opened, the pump read nothing: the app gets its stream back as it gave it. */
    unsend() {
      producer.release?.()
      channel.abort()
    },
  }
}
