export { getConnectionOptions }

import type { ClientConnectionOptions } from '../../wire-protocol/channel/client/ClientConnection.js'
import type { Session } from '../../wire-protocol/channel/client/Session.js'
import type { ChannelTransports } from '../../wire-protocol/constants.js'

/** The connection a call's channels ride, as its context configures it. */
function getConnectionOptions(callContext: {
  channel: { transports: ChannelTransports }
  connectionKey?: string
  channelIdleTimeout?: number
  headers: Record<string, string> | undefined
  fetch: typeof globalThis.fetch | undefined
  session: Session
}): ClientConnectionOptions {
  return {
    transports: callContext.channel.transports,
    connectionKey: callContext.connectionKey,
    headers: callContext.headers,
    fetchImpl: (callContext.fetch ?? globalThis.fetch).bind(globalThis),
    session: callContext.session,
    idleTimeout: callContext.channelIdleTimeout ?? callContext.session.idleTimeout,
  }
}
