export { asyncGeneratorReviver }
export { readGenerator }

import type { ReviverType, AsyncGeneratorContract, ClientReviverContext, StreamSource } from '../../types.js'
import { parse } from '@brillout/json-serializer/parse'
import { textDecoder } from '../../../wire/envelope.js'
import { SERIALIZER_PREFIX_GENERATOR } from '../../../constants.js'
import { createSourceGenerator } from '../../createSourceGenerator.js'

const asyncGeneratorReviver: ReviverType<AsyncGeneratorContract, ClientReviverContext> = {
  prefix: SERIALIZER_PREFIX_GENERATOR,
  revive: (metadata, context) => readGenerator(context.receiveStream(metadata)),
}

/** The async generator of the values that `source`'s chunks hold. */
function readGenerator({ readNextChunk, cancel, abort }: StreamSource) {
  const generator = createSourceGenerator({
    async next() {
      const chunk = await readNextChunk()
      if (chunk === null) return { done: true, value: undefined }
      return { done: false, value: parse(textDecoder.decode(chunk)) }
    },
    cancel,
  })
  return { ...generator, abort }
}
