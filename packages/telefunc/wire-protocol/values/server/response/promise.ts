export { promiseReplacer }

import type { StreamingReplacerType, PromiseContract, ServerReplacerContext } from '../../types.js'
import { stringify } from '@brillout/json-serializer/stringify'
import { isPromise } from '../../../../utils/isPromise.js'
import { textEncoder } from '../../../wire/envelope.js'
import { SERIALIZER_PREFIX_PROMISE } from '../../../constants.js'

const promiseReplacer: StreamingReplacerType<PromiseContract, ServerReplacerContext> = {
  prefix: SERIALIZER_PREFIX_PROMISE,
  detect: (value): value is Promise<unknown> => isPromise(value),
  replace: (value, context) => {
    const { metadata, close, abort } = context.sendStream(() => promiseReplacer.createProducer(value))
    return { metadata, close, abort }
  },
  createProducer: (value) => {
    // Its rejection is the first pull's to throw, which can come after a channel attaches: never an unhandled one.
    const promise = Promise.resolve(value)
    promise.catch(() => {})
    let settled = false
    return {
      async next() {
        if (settled) return { done: true, value: undefined }
        settled = true
        return { done: false, value: textEncoder.encode(stringify(await promise)) }
      },
      // Promises can't be cancelled
      cancel() {},
    }
  },
}
