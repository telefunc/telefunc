export { functionReplacer }

import type { FunctionContract, ReplacerType, ServerReplacerContext } from '../../types.js'
import { SERIALIZER_PREFIX_FUNCTION, FN_SHIELD_ERROR_KEY } from '../../../constants.js'
import { ServerChannel } from '../../../channel/server/ServerChannel.js'
import { checkReturnedCall } from '../../../../node/server/shield/check.js'
import { ShieldRefusal } from '../../../../node/server/shield/ShieldRefusal.js'
import { assert } from '../../../../utils/assert.js'
import { assertIsNotBrowser } from '../../../../utils/assertIsNotBrowser.js'
import { mapMaybePromise } from '../../../../utils/mapMaybePromise.js'
assertIsNotBrowser()

/** Tells the page that its arguments are refused. The server log says why. */
const REFUSED = { [FN_SHIELD_ERROR_KEY]: true }

const functionReplacer: ReplacerType<FunctionContract, ServerReplacerContext> = {
  prefix: SERIALIZER_PREFIX_FUNCTION,
  detect(value): value is FunctionContract['value'] {
    return typeof value === 'function'
  },
  replace(fn, { registerChannel, answerCall, later, maxFrameBytes }) {
    const channel = new FunctionChannel({ ack: true })
    registerChannel(channel)
    channel.listen((args) => answerCall(() => call(args)))

    function call(input: unknown) {
      return mapMaybePromise(checkReturnedCall(fn, input, later), (checked) => {
        if (checked instanceof ShieldRefusal) return REFUSED
        const { handler, args } = checked
        return handler(...args)
      })
    }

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
