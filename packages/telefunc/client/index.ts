import { config } from './clientConfig.js'
export { config }
export type {
  ConfigUser as ClientConfig,
  ChannelConfigUser as ChannelConfig,
  StreamConfigUser as StreamConfig,
} from './clientConfig.js'
// TO-DO/next-major: remove this redundant export
export { config as telefuncConfig }
export { onAbort, onTelefunctionRemoteCallError } from './remoteTelefunctionCall/onAbort.js'
export { abort } from './abort.js'
export { close } from './close.js'
export { Abort, type AbortError } from '../shared/Abort.js'
export { ShieldValidationError, isShieldValidationError, type ShieldIssue } from '../shared/ShieldValidationError.js'
export { withContext } from './withContext.js'
export { createClient } from './createClient.js'
export type { Client, ClientOptions } from './createClient.js'
export { ConnectionError } from './ConnectionError.js'
export { NetworkError } from '../shared/NetworkError.js'
export {
  ChannelClosedError,
  ChannelOverflowError,
  ChannelCloseUnknownError,
} from '../wire-protocol/channel/channelErrors.js'
export type { ChannelPublishInfo, Unsubscribe } from '../wire-protocol/channel/channel.js'
export type { ChannelTransports, StreamTransport } from '../wire-protocol/constants.js'

export type { TelefuncClientExtension } from './extensions.js'
export type {
  TypeContract,
  ReplacerType,
  ReviverType,
  ClientReplacerContext,
  ClientReviverContext,
} from '../wire-protocol/values/types.js'

export { remoteTelefunctionCall as __remoteTelefunctionCall } from './remoteTelefunctionCall.js'
