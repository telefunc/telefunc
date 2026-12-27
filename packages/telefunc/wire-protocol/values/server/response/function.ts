export { functionReplacer }

import type { FunctionContract, ReplacerType, ServerReplacerContext } from '../../types.js'
import { SERIALIZER_PREFIX_FUNCTION, FN_SHIELD_ERROR_KEY } from '../../../constants.js'

import { ServerChannel } from '../../../channel/server/ServerChannel.js'
import { assert } from '../../../../utils/assert.js'
import { assertIsNotBrowser } from '../../../../utils/assertIsNotBrowser.js'
assertIsNotBrowser()

const functionReplacer: ReplacerType<FunctionContract, ServerReplacerContext> = {
  prefix: SERIALIZER_PREFIX_FUNCTION,
  detect(value): value is FunctionContract['value'] {
    return typeof value === 'function'
  },
  replace(fn, { registerChannel, answerCall, validators, maxFrameBytes }) {
    const channel = new FunctionChannel({ ack: true })
    registerChannel(channel)
    const validateArgs = validators.get('args')
    channel.listen((args) =>
      answerCall(() => {
        // The validator auto-logs the full message server-side via `config.log.shieldErrors`.
        // Return a marker-only payload so the client sees just the canonical generic message.
        if (validateArgs && validateArgs(...args) !== true) return { [FN_SHIELD_ERROR_KEY]: true }
        return fn(...args)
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
