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
    let settled = false
    return {
      async next() {
        if (settled) return { done: true, value: undefined }
        settled = true
        return { done: false, value: textEncoder.encode(stringify(await value)) }
      },
      // Promises can't be cancelled
      cancel() {},
    }
  },
}
