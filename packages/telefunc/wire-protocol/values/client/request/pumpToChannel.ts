export { pumpClientProducerToChannel }

import { textEncoder } from '../../../wire/envelope.js'
import type { ClientChannel } from '../../../channel/client/ClientChannel.js'
import type { StreamingProducer } from '../../types.js'
import { pumpToChannel } from '../../sendChunks.js'
import { channelLifetime } from './channelLifetime.js'

const NO_DETAIL = textEncoder.encode('{}')

/** Pumps a producer's chunks to the server over `channel`, its own, and returns its metadata and lifetime handles. */
function pumpClientProducerToChannel(createProducer: () => StreamingProducer, channel: ClientChannel) {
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
