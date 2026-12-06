export { asyncGeneratorReplacer }

import type { StreamingReplacerType, AsyncGeneratorContract, ServerReplacerContext } from '../../types.js'
import { stringify } from '@brillout/json-serializer/stringify'
import { isAsyncGenerator } from '../../../../utils/isAsyncGenerator.js'
import { isPromise } from '../../../../utils/isPromise.js'
import { textEncoder } from '../../../wire/envelope.js'
import { SERIALIZER_PREFIX_GENERATOR } from '../../../constants.js'

const asyncGeneratorReplacer: StreamingReplacerType<AsyncGeneratorContract, ServerReplacerContext> = {
  prefix: SERIALIZER_PREFIX_GENERATOR,
  detect: (value): value is AsyncGenerator<unknown> => isAsyncGenerator(value) && !isPromise(value),
  replace: (value, context) => {
    const { metadata, close, abort } = context.sendStream(() => asyncGeneratorReplacer.createProducer(value))
    return { metadata, close, abort }
  },
  createProducer: (value) => ({
    async next() {
      const result = await value.next()
      return result.done ? result : { done: false, value: textEncoder.encode(stringify(result.value)) }
    },
    cancel() {
      // Nothing awaits this: it rejects with an error from the generator's finally.
      value.return(undefined).catch(() => {})
    },
  }),
}
