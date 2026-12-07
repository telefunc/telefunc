export { getConnectionOptions }

import type { ConnectionOptions } from '../../wire-protocol/channel/client/ClientChannel.js'
import type { Session } from '../../wire-protocol/channel/client/Session.js'
import type { ChannelTransports } from '../../wire-protocol/constants.js'

/** The connection a call's channels ride, as its context configures it. */
function getConnectionOptions(callContext: {
  channel: { transports: ChannelTransports }
  connectionKey?: string
  channelIdleTimeout?: number
  headers?: Record<string, string> | null
  session: Session
  fetch: typeof globalThis.fetch
}): ConnectionOptions {
  return {
    session: callContext.session,
    fetch: callContext.fetch,
    transports: callContext.channel.transports,
    connectionKey: callContext.connectionKey,
    headers: callContext.headers ?? undefined,
    idleTimeout: callContext.channelIdleTimeout,
  }
}
