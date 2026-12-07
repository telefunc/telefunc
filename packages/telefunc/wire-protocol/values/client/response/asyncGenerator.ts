export { asyncGeneratorReviver }

import type { ReviverType, AsyncGeneratorContract, ClientReviverContext } from '../../types.js'
import { parse } from '@brillout/json-serializer/parse'
import { textDecoder } from '../../../wire/envelope.js'
import { SERIALIZER_PREFIX_GENERATOR } from '../../../constants.js'

const asyncGeneratorReviver: ReviverType<AsyncGeneratorContract, ClientReviverContext> = {
  prefix: SERIALIZER_PREFIX_GENERATOR,
  revive: (metadata, context) => {
    const source = context.receiveStream(metadata)
    let ended = false
    let onEnd: (() => void) | undefined
    const end = () => {
      if (ended) return
      ended = true
      onEnd?.()
      onEnd = undefined
    }
    source.onEnd?.(end)
    const gen = (async function* () {
      try {
        while (true) {
          const chunk = await source.readNextChunk()
          if (chunk === null) return
          yield parse(textDecoder.decode(chunk))
        }
      } finally {
        await source.cancel()
        end()
      }
    })()
    const origReturn = gen.return.bind(gen)
    gen.return = async (...args: Parameters<typeof origReturn>) => {
      const cancelled = source.cancel()
      try {
        return await origReturn(...args)
      } finally {
        await cancelled
        end()
      }
    }
    return {
      value: gen,
      async close() {
        await gen.return()
      },
      abort: source.abort,
      onEnd(callback) {
        if (ended) callback()
        else onEnd = callback
      },
    }
  },
}
