export { channelReplacer }

import type { ChannelContract, ReplacerType, ServerReplacerContext } from '../../types.js'
import { SERIALIZER_PREFIX_CHANNEL } from '../../../constants.js'

import { ServerChannel } from '../../../channel/server/ServerChannel.js'
import { assertIsNotBrowser } from '../../../../utils/assertIsNotBrowser.js'
assertIsNotBrowser()

const channelReplacer: ReplacerType<ChannelContract, ServerReplacerContext> = {
  prefix: SERIALIZER_PREFIX_CHANNEL,
  detect(value): value is ChannelContract['value'] {
    return ServerChannel.isServerChannel(value)
  },
  replace(channel, context) {
    context.registerChannel(channel)
    const { maxFrameBytes } = context
    const metadata: ChannelContract['metadata'] = { channelId: channel.id, maxFrameBytes }
    if (channel.ack) metadata.ack = channel.ack
    return {
      metadata,
      async close() {
        await channel.close()
      },
      abort(abortError) {
        channel.abort(abortError.abortValue)
      },
    }
  },
}
