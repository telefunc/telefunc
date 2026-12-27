export { functionReplacer }

import type { FunctionContract, ReplacerType, ServerReplacerContext } from '../../types.js'
import { SERIALIZER_PREFIX_FUNCTION, FN_SHIELD_ERROR_KEY } from '../../../constants.js'
import { shieldWrappers } from '../../../../node/server/shield.js'
import { mapMaybePromise } from '../../../../node/server/shield/standardSchema.js'
import { assertIsNotBrowser } from '../../../../utils/assertIsNotBrowser.js'
assertIsNotBrowser()

/** Tells the page that a shield refused its arguments. The server log says why. */
const REFUSED = { [FN_SHIELD_ERROR_KEY]: true }

const functionReplacer: ReplacerType<FunctionContract, ServerReplacerContext> = {
  prefix: SERIALIZER_PREFIX_FUNCTION,
  detect(value): value is FunctionContract['value'] {
    return typeof value === 'function'
  },
  replace(fn, { createChannel, validators, logInvalidData, maxFrameBytes }) {
    const channel = createChannel<readonly unknown[], unknown>({ ack: true })
    const wrapper = shieldWrappers.get(fn)
    const validateArgs = validators.get('args')
    channel.listen((args) => {
      if (wrapper) {
        return mapMaybePromise(wrapper.parse([...args]), (parsed) => {
          if (typeof parsed !== 'string') return wrapper.handler(...parsed)
          logInvalidData('args', parsed)
          return REFUSED
        })
      }
      if (validateArgs && validateArgs(...args) !== true) return REFUSED
      return fn(...args)
    })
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
