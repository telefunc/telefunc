export { asyncGeneratorReplacer, createAsyncGeneratorProducer }

import type { ReplacerType, AsyncGeneratorContract, ServerReplacerContext, StreamingProducer } from '../../types.js'
import { formatTelefuncId, type TelefuncId } from '../../../../shared/TelefuncId.js'
import { assertWarning } from '../../../../utils/assert.js'
import pc from '@brillout/picocolors'
import { stringify } from '@brillout/json-serializer/stringify'
import { createDeferred } from '../../../../utils/createDeferred.js'
import { createStopRace } from '../../../../utils/createStopRace.js'
import { isAsyncGenerator } from '../../../../utils/isAsyncGenerator.js'
import { textEncoder } from '../../../wire/envelope.js'
import { SERIALIZER_PREFIX_GENERATOR } from '../../../constants.js'

const asyncGeneratorReplacer: ReplacerType<AsyncGeneratorContract, ServerReplacerContext> = {
  prefix: SERIALIZER_PREFIX_GENERATOR,
  detect: (value): value is AsyncGenerator<unknown> => isAsyncGenerator(value),
  replace: (value, context) =>
    context.sendStream(() => createAsyncGeneratorProducer({ value, telefuncId: context.shield.telefuncId })),
}

function createAsyncGeneratorProducer({
  value,
  telefuncId,
}: { value: AsyncGenerator<unknown>; telefuncId: TelefuncId }): StreamingProducer {
  // A generator queues return() behind next(), which may itself be waiting for context.signal.
  const stopped = createDeferred<IteratorReturnResult<undefined>>()
  const race = createStopRace(stopped.promise)
  return {
    async next() {
      const result = await race(value.next())
      if (result.done !== true) return { done: false, value: textEncoder.encode(stringify(result.value)) }
      if (result.value !== undefined) {
        const source = formatTelefuncId(telefuncId)
        assertWarning(
          false,
          `A generator from ${source} returned a value. Only values sent with ${pc.code('yield')} reach the page.`,
          { onlyOnce: true },
        )
      }
      return result
    },
    cancel() {
      stopped.resolve({ done: true, value: undefined })
      // Nothing awaits this: it rejects with an error from the generator's finally.
      value.return(undefined).catch(() => {})
    },
  }
}
