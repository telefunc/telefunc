export { asyncGeneratorReplacer }

import type { StreamingReplacerType, AsyncGeneratorContract, ServerReplacerContext } from '../../types.js'
import { stringify } from '@brillout/json-serializer/stringify'
import { createDeferred } from '../../../../utils/createDeferred.js'
import { createStopRace } from '../../../../utils/createStopRace.js'
import { isAsyncGenerator } from '../../../../utils/isAsyncGenerator.js'
import { textEncoder } from '../../../wire/envelope.js'
import { SERIALIZER_PREFIX_GENERATOR } from '../../../constants.js'

const asyncGeneratorReplacer: StreamingReplacerType<AsyncGeneratorContract, ServerReplacerContext> = {
  prefix: SERIALIZER_PREFIX_GENERATOR,
  detect: (value): value is AsyncGenerator<unknown> => isAsyncGenerator(value),
  replace: (value, context) => {
    const { metadata, close, abort } = context.sendStream(() => asyncGeneratorReplacer.createProducer(value))
    return { metadata, close, abort }
  },
  createProducer(value) {
    // A generator queues return() behind next(), which may itself be waiting for context.signal.
    const stopped = createDeferred<IteratorReturnResult<undefined>>()
    const race = createStopRace(stopped.promise)
    return {
      async next() {
        const result = await race(value.next())
        if (result.done) return result
        return { done: false, value: textEncoder.encode(stringify(result.value)) }
      },
      cancel() {
        stopped.resolve({ done: true, value: undefined })
        // Nothing awaits this: it rejects with an error from the generator's finally.
        value.return(undefined).catch(() => {})
      },
    }
  },
}
