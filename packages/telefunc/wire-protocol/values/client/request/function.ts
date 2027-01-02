export { functionReplacer }

import type { ClientReplacerContext, ReplacerType, FunctionContract } from '../../types.js'
import { SERIALIZER_PREFIX_FUNCTION } from '../../../constants.js'
import { channelLifetime } from './channelLifetime.js'

const functionReplacer: ReplacerType<FunctionContract, ClientReplacerContext> = {
  prefix: SERIALIZER_PREFIX_FUNCTION,
  detect: (value): value is FunctionContract['value'] => typeof value === 'function',
  replace: (fn, context) => {
    const channel = context.createChannel<unknown, readonly unknown[]>({ ack: true })
    channel.listen((args) => fn(...args))
    return channelLifetime(channel)
  },
}
