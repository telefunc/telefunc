export { channelLifetime }

import type { ClientChannel } from '../../../channel/client/ClientChannel.js'

/** The metadata, `close()` and `abort()` of a value the page sends over `channel`. Out of the value's scope: the GC
 *  registry holds `close()` until the value is collected, so a `close()` that kept the value would keep it for good. */
function channelLifetime<ClientToServer, ServerToClient>(channel: ClientChannel<ClientToServer, ServerToClient>) {
  return {
    metadata: { channelId: channel.id },
    async close() {
      await channel.close()
    },
    onEnd(callback: () => void) {
      channel.onClose(callback)
    },
    abort() {
      channel.abort()
    },
  }
}
