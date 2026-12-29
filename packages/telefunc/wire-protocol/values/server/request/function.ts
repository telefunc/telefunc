export { functionReviver }

import type { FunctionContract, ReviverType, ServerReviverContext } from '../../types.js'
import { SERIALIZER_PREFIX_FUNCTION } from '../../../constants.js'
import { assertIsNotBrowser } from '../../../../utils/assertIsNotBrowser.js'
import { markHandled } from '../../../../utils/markHandled.js'
assertIsNotBrowser()

const functionReviver: ReviverType<FunctionContract, ServerReviverContext> = {
  prefix: SERIALIZER_PREFIX_FUNCTION,
  revive: ({ channelId }, { createChannel, shield }) => {
    const channel = createChannel({ id: channelId, ack: true })
    const fn = async (...args: unknown[]) => {
      const res = await channel.send(args, { ack: true })
      shield.check('return', res)
      return res
    }
    return {
      value: (...args: unknown[]) => markHandled(fn(...args)),
      async close() {
        await channel.close()
      },
      abort(abortError) {
        channel.abort(abortError.abortValue)
      },
    }
  },
}
