export { functionReplacer }

import type { FunctionContract, ReplacerType, ServerReplacerContext } from '../../types.js'
import { SERIALIZER_PREFIX_FUNCTION } from '../../../constants.js'
import { ServerChannel } from '../../../channel/server/ServerChannel.js'
import { assert } from '../../../../utils/assert.js'
import { assertIsNotBrowser } from '../../../../utils/assertIsNotBrowser.js'
assertIsNotBrowser()

const functionReplacer: ReplacerType<FunctionContract, ServerReplacerContext> = {
  prefix: SERIALIZER_PREFIX_FUNCTION,
  detect(value): value is FunctionContract['value'] {
    return typeof value === 'function'
  },
  replace(fn, { registerChannel, answerCall, maxFrameBytes }) {
    const channel = new FunctionChannel({ ack: true })
    registerChannel(channel)
    channel.listen((args) => answerCall(fn, args))
    const metadata: FunctionContract['metadata'] = { channelId: channel.id }
    if (maxFrameBytes) metadata.maxFrameBytes = maxFrameBytes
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

/** Its listener serializes its answers itself (`answerCall()`). */
class FunctionChannel extends ServerChannel<readonly unknown[], unknown> {
  protected override serializeAnswer(answer: unknown): string {
    assert(typeof answer === 'string')
    return answer
  }
}
