// The browser half of telefunc/__internal: what extension code shared with the browser imports.
export type { TELEFUNC_SHIELDS } from '../node/shared/transformer/shields/compiler/shieldKey.js'
export type {
  ShieldArg,
  StandardSchemaV1,
  InferInput,
  InferOutput,
} from '../node/server/shield/schema/StandardSchema.js'
export type { QueueMemory } from '../wire-protocol/channel/channelMessages.js'
export type { ChannelPublishAck, ChannelPublishInfo } from '../wire-protocol/channel/channel.js'
export { invokeChannelListener } from '../wire-protocol/channel/channel.js'
export { tetherTo, untether } from '../utils/wrapProxy.js'
export { MAX_CHANNELS_PER_CONNECTION, PUBLISH_HOLD_BYTES } from '../wire-protocol/constants.js'
export { isChannelOverflowError } from '../wire-protocol/channel/channelErrors.js'
export type { ClientBroadcast } from '../wire-protocol/channel/client/ClientBroadcast.js'

// Utilities the add-ons share with core.
export { createDeferred } from '../utils/createDeferred.js'
export { Fifo } from '../utils/Fifo.js'
export { soleAnswer, TWO_ANSWERS } from '../wire-protocol/channel/listenerAnswer.js'
export { getGlobalObject } from '../utils/getGlobalObject.js'
export { getOrCreate } from '../utils/getOrCreate.js'
export { isObject } from '../utils/isObject.js'
export { Listeners } from '../utils/Listeners.js'
export { markHandled } from '../utils/markHandled.js'
export { nextTurn } from '../wire-protocol/flowControl/macrotaskYield.js'
export { Tick } from '../utils/Tick.js'
export { unrefTimer } from '../utils/unrefTimer.js'
export { utf8ByteLength } from '../utils/utf8ByteLength.js'
