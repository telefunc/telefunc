export { pumpToChannel, PUMP_TAG, STREAM_CHUNK_PART_BYTES }

import { concat } from '../wire/envelope.js'
import { createStopRace } from '../../utils/createStopRace.js'
import { createDeferred } from '../../utils/createDeferred.js'
import { ChannelClosedError } from '../channel/channelErrors.js'
import type { ChannelBase } from '../channel/channel.js'
import type { StreamingProducer } from './types.js'

/** The first byte of each binary send of a stream's channel: `[DATA][chunk]`, `[PART][chunk's part]` where more of the
 *  chunk follows, `[ERROR][JSON error payload]`, or `[END]` at the producer's end, before its close: a stream whose
 *  channel closes without it was cut short. */
const PUMP_TAG = { DATA: 0x00, ERROR: 0x01, END: 0x02, PART: 0x03 } as const

/** A chunk larger than this goes in parts, each a message under the runtime's frame limit (32 MiB on Cloudflare) and
 *  under the smallest `maxMemory`; its reader gets the chunk whole. */
const STREAM_CHUNK_PART_BYTES = 1024 * 1024

const TAG_DATA = new Uint8Array([PUMP_TAG.DATA])
const TAG_ERROR = new Uint8Array([PUMP_TAG.ERROR])
const TAG_END = new Uint8Array([PUMP_TAG.END])
const TAG_PART = new Uint8Array([PUMP_TAG.PART])

type PumpChannel = Pick<ChannelBase, 'opened' | 'isClosed' | 'onClose' | 'close'> & {
  _sendBinary(data: Uint8Array): void | Promise<unknown>
}

type ChunkOptions = {
  /** The most bytes the peer takes in one message, where it says so. */
  maxMessageBytes?: () => number
  preserveEmptyChunks?: true
}

/** Pumps the producer's chunks through a stream's own `channel` once it opened, then closes it within
 *  `reconnectWindow()`: a peer that is away gets the stream's end once back. The channel's end cancels the producer at
 *  once, with its error if any, and `aborted` rejecting ends the pump with its error. What the producer throws goes as
 *  an error frame of `errorPayload(err)` while the channel is open. An empty chunk goes only with
 *  `preserveEmptyChunks`: an upload's reader takes none. */
async function pumpToChannel(
  channel: PumpChannel,
  producer: StreamingProducer,
  pump: {
    aborted?: Promise<never>
    errorPayload: (err: unknown) => Uint8Array<ArrayBuffer>
    reconnectWindow: () => number
  } & ChunkOptions,
): Promise<void> {
  const ended = createDeferred<null>()
  // A producer's cancel is idempotent: the channel's end and the pump's own each cancel it.
  const cancel = (err: Error | null) => {
    ended.resolve(null)
    producer.cancel(err ?? undefined)
  }
  channel.onClose(cancel)
  const stop = pump.aborted ? Promise.race([pump.aborted, ended.promise]) : ended.promise
  try {
    if ((await Promise.race([channel.opened, stop])) === null) return
    await sendChunks(channel, producer, stop, pump)
  } catch (err) {
    // A channel that ended has nothing to report: `opened` rejects with what ended it, and a send mid-way with
    // ChannelClosedError.
    if (err instanceof ChannelClosedError) return
    const payload = pump.errorPayload(err)
    if (channel.isClosed) return
    try {
      await Promise.race([channel._sendBinary(concat(TAG_ERROR, payload)), stop])
    } catch {
      // The channel ended, or the pump stopped: it doesn't wait for its peer to take the frame.
    }
  } finally {
    cancel(null)
    channel.close({ timeout: pump.reconnectWindow() })
  }
}

/** Sends the producer's chunks, each in parts with its last tagged `DATA`, then its end. `stop` resolving null ends it,
 *  and rejecting throws, also while a part waits for the peer's credit. */
async function sendChunks(
  channel: PumpChannel,
  producer: StreamingProducer,
  stop: Promise<null>,
  { maxMessageBytes, preserveEmptyChunks }: ChunkOptions,
): Promise<void> {
  const maxPartBytes = (maxMessageBytes?.() ?? Number.POSITIVE_INFINITY) - TAG_DATA.byteLength
  const partBytes = Math.min(STREAM_CHUNK_PART_BYTES, maxPartBytes)
  const race = createStopRace(stop)
  while (true) {
    const next = await race(producer.next())
    if (next === null) return
    if (next.done) {
      const pending = channel._sendBinary(TAG_END)
      if (pending) await race(pending)
      return
    }
    const chunk = next.value
    if (chunk.byteLength === 0 && !preserveEmptyChunks) continue
    let at = 0
    do {
      const end = at + partBytes
      const tag = end >= chunk.byteLength ? TAG_DATA : TAG_PART
      const pending = channel._sendBinary(concat(tag, chunk.subarray(at, end)))
      if (pending && (await race(pending)) === null) return
      at = end
    } while (at < chunk.byteLength)
  }
}
