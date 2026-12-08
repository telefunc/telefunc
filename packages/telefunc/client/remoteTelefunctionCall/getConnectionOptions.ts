export { getConnectionOptions }

import type { ConnectionOptions } from '../../wire-protocol/channel/client/ClientChannel.js'
import type { ChannelTransports } from '../../wire-protocol/constants.js'

/** The connection a call's channels ride, as its context configures it. */
function getConnectionOptions(callContext: {
  channel: { transports: ChannelTransports }
  connectionKey?: string
  channelIdleTimeout?: number
  headers: Record<string, string> | undefined
  fetch: typeof globalThis.fetch | undefined
  telefuncUrl: string
}): ConnectionOptions {
  return {
    transports: callContext.channel.transports,
    connectionKey: callContext.connectionKey,
    headers: callContext.headers,
    fetchImpl: (callContext.fetch ?? globalThis.fetch).bind(globalThis),
    telefuncUrl: callContext.telefuncUrl,
    idleTimeout: callContext.channelIdleTimeout,
  }
}
