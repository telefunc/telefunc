export { responseTypes }
export { ClientChannel } from '../../channel/client/ClientChannel.js'
export { ClientBroadcast } from '../../channel/client/ClientBroadcast.js'
export { ChannelStreamSource } from '../ChannelStreamSource.js'
export { pumpClientProducerToChannel } from './request/pumpToChannel.js'
export { throwStreamError } from './throwStreamError.js'

import { broadcastReviver } from './response/broadcast.js'
import { channelReviver } from './response/channel.js'
import { functionReviver } from './response/function.js'

/** The code of channels, and of the broadcasts, functions and streams that ride one, which the client loads with the
 *  first call that sends or receives one. */
const responseTypes = [broadcastReviver, channelReviver, functionReviver]
