export { createStreamProducer }

import { assertUsage } from '../../utils/assert.js'
import type { StreamingProducer } from './types.js'

/** The producer of `stream`'s chunks, each validated by `checkChunk` before it goes. The reader is taken at once, so
 *  that `cancel()` interrupts a pending read. */
function createStreamProducer(
  stream: ReadableStream<Uint8Array<ArrayBuffer>>,
  checkChunk = checkResponseChunk,
): StreamingProducer {
  const reader = stream.getReader()
  let released = false
  // The stream is the app's: at its end or on `cancel()`, whichever comes first, it is let go of at once for the app's
  // own `cancel()` or another read, while its source may still clean up.
  const letGo = (cancel: boolean, reason?: unknown): void => {
    if (released) return
    released = true
    // Nothing awaits it: a read that failed already threw its error.
    if (cancel) reader.cancel(reason).catch(() => {})
    reader.releaseLock()
  }
  return {
    async next() {
      if (released) return { done: true, value: undefined }
      const result = await reader.read()
      if (result.done) letGo(false)
      else checkChunk(result.value)
      return result
    },
    cancel: (reason) => letGo(true, reason),
  }
}

function checkResponseChunk(chunk: unknown): void {
  assertUsage(chunk instanceof Uint8Array, 'Stream chunks returned by a telefunction must be Uint8Array.')
}
