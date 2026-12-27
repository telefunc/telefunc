export { functionReplacer }

import type { FunctionContract, ReplacerType, ServerReplacerContext } from '../../types.js'
import { SERIALIZER_PREFIX_FUNCTION, FN_SHIELD_ERROR_KEY } from '../../../constants.js'
import { ServerChannel } from '../../../channel/server/ServerChannel.js'
import { logInvalidData, shieldWrappers } from '../../../../node/server/shield.js'
import { mapMaybePromise } from '../../../../node/server/shield/standardSchema.js'
import { assert } from '../../../../utils/assert.js'
import { assertIsNotBrowser } from '../../../../utils/assertIsNotBrowser.js'
assertIsNotBrowser()

/** Tells the page that a shield refused its arguments. The server log says why. */
const REFUSED = { [FN_SHIELD_ERROR_KEY]: true }

const functionReplacer: ReplacerType<FunctionContract, ServerReplacerContext> = {
  prefix: SERIALIZER_PREFIX_FUNCTION,
  detect(value): value is FunctionContract['value'] {
    return typeof value === 'function'
  },
  replace(fn, { registerChannel, answerCall, validators, shieldCtx, maxFrameBytes }) {
    const channel = new FunctionChannel({ ack: true })
    registerChannel(channel)
    const wrapper = shieldWrappers.get(fn)
    const validateArgs = validators.get('args')
    channel.listen((args) =>
      answerCall(() => {
        if (validateArgs && validateArgs(...args) !== true) return REFUSED
        if (!wrapper) return fn(...args)
        return mapMaybePromise(wrapper.parse([...args]), (parsed) => {
          if (typeof parsed !== 'string') return wrapper.handler(...parsed)
          logInvalidData('args', parsed, shieldCtx)
          return REFUSED
        })
      }),
    )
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
