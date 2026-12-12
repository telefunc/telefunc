export { promiseReviver }

import type { ReviverType, PromiseContract, ClientReviverContext } from '../../types.js'
import { parse } from '@brillout/json-serializer/parse'
import { addAsyncGeneratorMethods } from '../../../../utils/addAsyncGeneratorMethods.js'
import { textDecoder } from '../../../wire/envelope.js'
import { SERIALIZER_PREFIX_PROMISE } from '../../../constants.js'
import { readGenerator } from './asyncGenerator.js'

type PromiseRevived = ReturnType<ReviverType<PromiseContract, ClientReviverContext>['revive']> & {
  /** Guarded explicit close for `closeHandlers` only; `close` stays source-only so GC never retains `value`. */
  closeCall?: () => void
}

const promiseReviver: Omit<ReviverType<PromiseContract, ClientReviverContext>, 'revive'> & {
  revive: (metadata: PromiseContract['metadata'], context: ClientReviverContext) => PromiseRevived
} = {
  prefix: SERIALIZER_PREFIX_PROMISE,
  revive: (metadata, context) => {
    const source = context.receiveStream(metadata)
    const { readNextChunk, cancel, abort } = source
    // Set by its owner, which forgets the call once the generator it resolves to ends
    let onGeneratorEnd = () => {}
    const promise = readNextChunk().then((chunk) => {
      // The call resolved to an async generator, whose chunks follow
      if (metadata.call && chunk?.byteLength === 0) {
        const generator = readGenerator(source)
        generator.onEnd(() => onGeneratorEnd())
        return generator.value
      }
      cancel()
      if (!chunk) throw new Error('Stream ended before promise resolved')
      return parse(textDecoder.decode(chunk))
    })
    // Suppress unhandled-rejection noise for multiplexed promises a caller never awaits.
    promise.catch(() => {})
    const closeCall = metadata.call ? addAsyncGeneratorMethods(promise, { stop: cancel }) : undefined
    return {
      value: promise,
      close: cancel,
      closeCall,
      abort,
      onEnd: (callback: () => void) => {
        onGeneratorEnd = callback
      },
    }
  },
}
