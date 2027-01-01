export { promiseReplacer }

import type { ReplacerType, PromiseContract, ServerReplacerContext, StreamingProducer } from '../../types.js'
import type { TelefuncId } from '../../../../shared/TelefuncId.js'
import { stringify } from '@brillout/json-serializer/stringify'
import { isPromise } from '../../../../utils/isPromise.js'
import { isAsyncGenerator, isPendingCall } from '../../../../utils/isAsyncGenerator.js'
import { textEncoder } from '../../../wire/envelope.js'
import { SERIALIZER_PREFIX_PROMISE } from '../../../constants.js'
import { createAsyncGeneratorProducer } from './asyncGenerator.js'

const promiseReplacer: ReplacerType<PromiseContract, ServerReplacerContext> = {
  prefix: SERIALIZER_PREFIX_PROMISE,
  detect: (value): value is Promise<unknown> => isPromise(value),
  replace: (value, context) => {
    const { metadata, close, abort } = context.sendStream(() =>
      createPromiseProducer({ value, telefuncId: context.shield.telefuncId }),
    )
    // It ends by itself
    if (!isPendingCall(value)) return { metadata, close() {}, abort }
    return { metadata: { ...metadata, call: true }, close, abort }
  },
}

function createPromiseProducer({
  value,
  telefuncId,
}: { value: Promise<unknown>; telefuncId: TelefuncId }): StreamingProducer {
  // Its rejection is the first pull's to throw, which can come after a channel attaches: never an unhandled one.
  const promise = Promise.resolve(value)
  promise.catch(() => {})
  let settled = false
  let isCancelled = false
  let generator: StreamingProducer | null = null
  return {
    async next() {
      if (generator) return generator.next()
      if (settled) return { done: true, value: undefined }
      settled = true
      const result = await promise
      if (!isPendingCall(value) || !isAsyncGenerator(result)) {
        return { done: false, value: textEncoder.encode(stringify(result)) }
      }
      if (!isCancelled) generator = createAsyncGeneratorProducer({ value: result, telefuncId })
      // An empty chunk, which no value serializes to, tells the page that the generator's chunks follow
      return { done: false, value: new Uint8Array(0) }
    },
    cancel() {
      if (isCancelled) return
      isCancelled = true
      if (generator) return generator.cancel()
      // Promises can't be cancelled, but the generator that a call resolves to after its cancel is ended at once
      if (isPendingCall(value)) void endLateGenerator(promise)
    },
  }
}

async function endLateGenerator(promise: Promise<unknown>): Promise<void> {
  try {
    const result = await promise
    if (isAsyncGenerator(result)) await result.return(undefined)
  } catch {
    // Its failure was the call's or the generator's to report, and nothing reads either anymore
  }
}
