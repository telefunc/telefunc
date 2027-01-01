export { serve, telefunc } from './telefunc.js'
export type { HttpResponse } from './runTelefunc.js'
import { config } from './serverConfig.js'
export { config }
export { config as telefuncConfig }
export { getContext, provideTelefuncContext } from './context/getContext.js'
export { getRawContext } from './context/context.js'
export { PROVIDED_CONTEXT } from './context/getContext.js'
export { REQUEST_CONTEXT } from './context/requestContext.js'
export type { Context } from './context/context.js'
export { Abort, type AbortError } from './Abort.js'
export { download } from '../../wire-protocol/values/download.js'
export type { FileDownload, BlobDownload, DownloadProgress } from '../../wire-protocol/values/types.js'
export { ShieldValidationError, isShieldValidationError, type ShieldIssue } from '../../shared/ShieldValidationError.js'
export { shield } from './shield.js'
export type { BuiltinShield } from './shield/builtin.js'
export type { ValueShield } from './shield/ValueShield.js'
export { onBug } from './runTelefunc/onBug.js'
export { Channel } from '../../wire-protocol/channel/server/ServerChannel.js'
export { Broadcast, BroadcastChannel } from '../../wire-protocol/channel/server/ServerBroadcast.js'
export type { BroadcastTransport } from '../../wire-protocol/backend/TransportBroadcastDriver.js'
export {
  ChannelClosedError,
  ChannelOverflowError,
  ChannelCloseUnknownError,
  ChannelPageLeftError,
} from '../../wire-protocol/channel/channelErrors.js'
export { NetworkError } from '../../shared/NetworkError.js'
export { BackendError } from '../../wire-protocol/backend/BackendError.js'
export type { BackendErrorCode } from '../../wire-protocol/backend/BackendError.js'
export type { ChannelBase, ClientChannel, Unsubscribe } from '../../wire-protocol/channel/channel.js'
export type { ChannelPublishInfo } from '../../wire-protocol/channel/channel.js'
export type { ChannelTransports, StreamTransport } from '../../wire-protocol/constants.js'
export type { TelefuncServerExtension } from './extensions.js'
export type {
  TypeContract,
  ReplacerType,
  ReviverType,
  StreamingReplacerType,
  ServerReplacerContext,
  ServerReviverContext,
} from '../../wire-protocol/values/types.js'

// TO-DO/next-major-release: remove
export type { Telefunc } from './context/TelefuncNamespace.js'

export { decorateTelefunction as __decorateTelefunction } from './runTelefunc/decorateTelefunction.js'

import { assertUsage } from '../../utils/assert.js'
import { hasProp } from '../../utils/hasProp.js'

assertServerSide()

function assertServerSide() {
  const isBrowser = typeof window !== 'undefined' && hasProp(window.document?.body, 'innerHTML')
  assertUsage(
    !isBrowser,
    [
      'You are loading the `telefunc` module in the browser, but',
      'the `telefunc` module can only be imported in Node.js.',
    ].join(' '),
  )
}
