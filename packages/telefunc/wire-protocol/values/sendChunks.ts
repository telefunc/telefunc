export { sendChunks, PUMP_TAG }

import { concat } from '../wire/envelope.js'
import { createStopRace } from '../../utils/createStopRace.js'
import type { StreamingProducer } from './types.js'

/** The first byte of each binary send of a stream's channel: `[DATA][chunk]`, `[PART][chunk's part]` where more of the
 *  chunk follows, `[ERROR][JSON error payload]`, or `[END]` at the producer's end, before its close: a stream whose
 *  channel closes without it was cut short. */
const PUMP_TAG = { DATA: 0x00, ERROR: 0x01, END: 0x02, PART: 0x03 } as const

/** A chunk larger than this goes in parts, each a message under every channel's frame limit (32 MiB on Cloudflare) and
 *  under the smallest `maxMemory`; its reader gets the chunk whole. */
const STREAM_CHUNK_PART_BYTES = 1024 * 1024

const TAG_DATA = new Uint8Array([PUMP_TAG.DATA])
const TAG_END = new Uint8Array([PUMP_TAG.END])
const TAG_PART = new Uint8Array([PUMP_TAG.PART])

type ChunkChannel = {
  sendBinary(data: Uint8Array): Promise<void>
  _sendBinary(data: Uint8Array): void | Promise<unknown>
}

/** Sends the producer's chunks, each in parts with its last tagged `TAG_DATA`, then its end. `stop` resolving null ends
 *  it, and rejecting throws, also while a part waits for the page's credit. */
async function sendChunks(
  channel: ChunkChannel,
  producer: StreamingProducer,
  stop: Promise<null>,
  options?: { preserveEmptyChunks: true },
): Promise<void> {
  const race = createStopRace(stop)
  while (true) {
    const next = await race(producer.chunks.next())
    if (next === null) return
    if (next.done) {
      channel.sendBinary(TAG_END)
      return
    }
    const chunk = next.value
    if (chunk.byteLength === 0 && !options?.preserveEmptyChunks) continue
    let at = 0
    do {
      const end = at + STREAM_CHUNK_PART_BYTES
      const tag = end >= chunk.byteLength ? TAG_DATA : TAG_PART
      const pending = channel._sendBinary(concat(tag, chunk.subarray(at, end)))
      if (pending && (await race(pending)) === null) return
      at = end
    } while (at < chunk.byteLength)
  }
}
