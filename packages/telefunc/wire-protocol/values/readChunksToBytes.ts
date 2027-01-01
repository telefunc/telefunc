export { readChunksToBytes }

import { getStreamCompletionError } from './getStreamCompletionError.js'
import type { StreamReadOptions } from './types.js'

// `isCancelled()` distinguishes consumer-cancel from natural EOF — both surface as `null`
// from `readNextChunk()` per WHATWG Streams. Without this, a cancelled stream silently
// produces a partial buffer.
async function readChunksToBytes(opts: {
  readNextChunk: () => Promise<Uint8Array<ArrayBuffer> | null>
  cancel: () => void
  isCancelled: () => boolean
  readOptions?: StreamReadOptions
}): Promise<Uint8Array<ArrayBuffer>> {
  const chunks: Uint8Array<ArrayBuffer>[] = []
  let total = 0
  try {
    while (true) {
      const chunk = await opts.readNextChunk()
      if (chunk === null) break
      chunks.push(chunk)
      total += chunk.byteLength
      opts.readOptions?.onChunk?.(chunk.byteLength)
    }
  } catch (err) {
    opts.cancel()
    throw err
  }
  const completionError = getStreamCompletionError({
    wasCancelled: opts.isCancelled(),
    received: total,
    readOptions: opts.readOptions,
  })
  if (completionError) {
    throw completionError
  }
  const out = new Uint8Array(total)
  let offset = 0
  for (const c of chunks) {
    out.set(c, offset)
    offset += c.byteLength
  }
  return out
}
