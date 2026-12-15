export { functionReplacer }

import type { FunctionContract } from '../../types.js'
import type { ChannelReplacerType } from './registry.js'
import { SERIALIZER_PREFIX_FUNCTION } from '../../../constants.js'
import { randomUuid } from '../../../../utils/randomUuid.js'
import { channelLifetime } from './channelLifetime.js'

const functionReplacer: ChannelReplacerType<FunctionContract> = {
  prefix: SERIALIZER_PREFIX_FUNCTION,
  detect: (value): value is FunctionContract['value'] => typeof value === 'function',
  replace: (fn) => {
    const channelId = randomUuid()
    return {
      metadata: { channelId },
      open: ({ ClientChannel }, connection) => {
        const channel = new ClientChannel<unknown, readonly unknown[]>({ channelId, ack: true, connection })
        channel.listen((args) => fn(...args))
        return channelLifetime(channel)
      },
    }
  },
}
