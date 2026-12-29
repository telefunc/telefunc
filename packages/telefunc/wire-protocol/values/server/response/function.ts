export { functionReplacer }

import type { FunctionContract, ReplacerType, ServerReplacerContext } from '../../types.js'
import { SERIALIZER_PREFIX_FUNCTION } from '../../../constants.js'
import { ServerChannel } from '../../../channel/server/ServerChannel.js'
import { callReturnedFunction } from '../../../../node/server/shield/callReturnedFunction.js'
import { assertIsNotBrowser } from '../../../../utils/assertIsNotBrowser.js'
assertIsNotBrowser()

const functionReplacer: ReplacerType<FunctionContract, ServerReplacerContext> = {
  prefix: SERIALIZER_PREFIX_FUNCTION,
  detect(value): value is FunctionContract['value'] {
    return typeof value === 'function'
  },
  replace(fn, { registerChannel, serializeAnswer, shield, maxFrameBytes }) {
    const channel = new FunctionChannel(serializeAnswer)
    registerChannel(channel)
    channel.listen((args) => callReturnedFunction(fn, args, shield))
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

/** The page sends the arguments of a call, and gets what the function returns. */
class FunctionChannel extends ServerChannel<unknown, unknown> {
  constructor(private readonly serialize: (answer: unknown) => string) {
    super({ ack: true })
  }

  protected override serializeAnswer(answer: unknown): string {
    return this.serialize(answer)
  }
}
