export { toAsyncGenerator }

import { isAsyncGenerator } from './isAsyncGenerator.js'

/** What a call resolved to, as an async generator. Any other value is given once: Solid iterates over a call's promise,
 *  because it has `Symbol.asyncIterator`. */
function toAsyncGenerator(value: unknown): AsyncGenerator<unknown> {
  if (isAsyncGenerator(value)) return value
  return (async function* () {
    yield value
  })()
}
