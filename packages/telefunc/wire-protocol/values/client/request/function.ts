export { functionReplacer }

import type { ClientReplacerContext, ReplacerType, FunctionContract } from '../../types.js'
import { SERIALIZER_PREFIX_FUNCTION } from '../../../constants.js'

const functionReplacer: ReplacerType<FunctionContract, ClientReplacerContext> = {
  prefix: SERIALIZER_PREFIX_FUNCTION,
  detect: (value): value is FunctionContract['value'] => typeof value === 'function',
  replace: (fn, context) => {
    const handles = context.createChannel<unknown, readonly unknown[]>({ ack: true }, (channel) => {
      channel.listen((args) => fn(...args))
    })
    const { channelId, close, abort } = handles
    return { metadata: { channelId }, close, abort }
  },
}
