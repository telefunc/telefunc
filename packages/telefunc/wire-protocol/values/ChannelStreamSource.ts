export { ChannelStreamSource }

import { concatAll } from '../wire/envelope.js'
import { PUMP_TAG } from './sendChunks.js'
import { NetworkError } from '../../shared/NetworkError.js'
import { ChannelOverflowError } from '../channel/channelErrors.js'
import { assert } from '../../utils/assert.js'
import { assertProtocol } from '../wire/protocolViolation.js'
import { createReadableChunkStream } from './createReadableChunkStream.js'
import { readChunksToBytes } from './readChunksToBytes.js'
import { Fifo } from '../../utils/Fifo.js'
import type { ChannelBase } from '../channel/channel.js'
import type { QueueMemory } from '../channel/channelMessages.js'
import type { AbortError } from '../../shared/Abort.js'
import type { StreamReadOptions, StreamSource } from './types.js'

type StreamSourceOptions = {
  /** Throws an error frame's payload as its caller's error (`throwStreamError`). Without it, as on a server reading a
   *  client's upload, an error frame throws `UPLOAD_FAILED_TEXT`. */
  throwError?: (payload: Uint8Array<ArrayBuffer>) => never
  /** Where the parts of an unfinished chunk count: on a server, the ledger; a page counts nothing. */
  memory?: QueueMemory
  isolated?: boolean
}

/** The client's pump sends no detail of its source's error. */
const UPLOAD_FAILED_TEXT = "Stream ended: the client's ReadableStream failed before its end"
const CHUNK_OVERFLOW_TEXT =
  'Stream ended: a chunk of it passed the most for one channel, or config.channel.maxMemory is held; send smaller chunks'

/**
 * Receives the tagged binary frames of a stream's channel (`PUMP_TAG`) with credit-based backpressure.
 *
 * Used by both directions:
 * - Client response: receives chunks from server-side channel pump
 * - Server request: receives chunks from client-side channel pump
 *
 * Raw frames are queued as-is; tags are parsed at dequeue time in readNextFrame.
 * This naturally preserves frame ordering — all data before an error is delivered
 * before the error is thrown.
 */
class ChannelStreamSource implements StreamSource {
  private readonly queue = new Fifo<{ frame: Uint8Array<ArrayBuffer>; onConsumed: () => void }>()
  private wake: (() => void) | null = null
  /** How the stream ended: its producer's END frame, or its channel closing, with `error` or cleanly (`null`). */
  private end: { tag: 'open' } | { tag: 'ended' } | { tag: 'closed'; error: Error | null } = { tag: 'open' }
  /** The reader cancelled, whether or not the stream ended. */
  private cancelled = false
  private cancellation?: Promise<void>
  private readonly channel: ChannelBase
  private readonly throwError: StreamSourceOptions['throwError']
  private readonly memory: StreamSourceOptions['memory']
  readonly cancelImmediately?: () => void

  constructor(channel: ChannelBase, { throwError, memory, isolated }: StreamSourceOptions = {}) {
    this.channel = channel
    this.throwError = throwError
    this.memory = memory
    if (isolated) {
      this.cancelImmediately = () => {
        this.discard()
        channel.abort()
      }
    }

    channel.listenBinary((frame) => {
      // A cancelled reader takes nothing more: what arrives is let go of as it comes.
      if (this.cancelled) return
      return new Promise<void>((resolve) => {
        this.queue.push({ frame: frame as Uint8Array<ArrayBuffer>, onConsumed: resolve })
        this.wakeReader()
      })
    })

    channel.onClose((err) => {
      if (this.end.tag === 'open') this.end = { tag: 'closed', error: err }
      this.wakeReader()
    })
  }

  /** The producer's next chunk, one sent in parts joined: a value's reviver parses a chunk as one serialized value. */
  readonly readNextChunk = async (): Promise<Uint8Array<ArrayBuffer> | null> => {
    const frame = await this.readNextFrame()
    if (frame === null) return null
    if (frame[0] === PUMP_TAG.PART) return this.readChunkInParts(frame)
    return frame.subarray(1)
  }

  readonly bytes = (opts?: StreamReadOptions) => readChunksToBytes(this.readNextChunk, () => this.cancelled, opts)

  /** Pulls only as the consumer reads, so the channel's credit reflects what the app took, not what a stream's queue
   *  holds. */
  readonly stream = (opts?: StreamReadOptions) =>
    createReadableChunkStream({
      readNextChunk: this.readNextChunk,
      cancel: this.cancel,
      isCancelled: () => this.cancelled,
      readOptions: opts,
      highWaterMark: 0,
    })

  /** Lets go of what the queue holds, so the channel's memory and credit return now rather than at its close. */
  readonly cancel = (): Promise<void> => {
    if (this.cancellation) return this.cancellation
    this.discard()
    return (this.cancellation = this.closeChannel())
  }

  private discard(): void {
    this.cancelled = true
    for (let entry = this.queue.shift(); entry !== undefined; entry = this.queue.shift()) entry.onConsumed()
    this.wakeReader()
  }

  private async closeChannel(): Promise<void> {
    try {
      await this.channel.close()
    } catch {
      // The reader has already cancelled.
    }
  }

  readonly onEnd = (callback: () => void): void => {
    this.channel.onClose(callback)
  }

  readonly abort = (e: AbortError): void => this.channel.abort(e.abortValue, e.message)

  /** The chunk whose first part is `first`. Its parts left the channel's queue, their credit returned, so they count
   *  toward `memory` until this read returns or throws, and a part that doesn't fit ends the read. */
  private async readChunkInParts(first: Uint8Array<ArrayBuffer>): Promise<Uint8Array<ArrayBuffer> | null> {
    // Local, so a read that is cancelled, fails or ends keeps none of the parts it read.
    const parts: Uint8Array<ArrayBuffer>[] = []
    let held = 0
    try {
      for (let frame: Uint8Array<ArrayBuffer> | null = first; frame !== null; frame = await this.readNextFrame()) {
        parts.push(frame.subarray(1))
        if (frame[0] !== PUMP_TAG.PART) return concatAll(parts)
        if (this.memory && !this.memory.tryHold(frame.byteLength)) throw new ChannelOverflowError(CHUNK_OVERFLOW_TEXT)
        held += frame.byteLength
      }
      if (this.cancelled) return null
      throw new NetworkError('Stream ended mid-chunk', true)
    } finally {
      this.memory?.letGo(held)
    }
  }

  /** The stream's next data frame, a chunk or a part of one: null at its end, and an error frame throws. */
  private async readNextFrame(): Promise<Uint8Array<ArrayBuffer> | null> {
    while (this.queue.length === 0) {
      if (this.cancelled || this.end.tag === 'ended') return null
      if (this.end.tag === 'closed') return this.endOfClosed(this.end.error)
      await new Promise<void>((r) => {
        this.wake = r
      })
    }
    const entry = this.queue.shift()
    assert(entry)
    // Signal the channel that this frame has been consumed — drives window updates.
    entry.onConsumed()
    const tag = entry.frame[0]
    if (tag === PUMP_TAG.END) {
      this.end = { tag: 'ended' }
      return null
    }
    if (tag === PUMP_TAG.ERROR) {
      this.throwError?.(entry.frame.subarray(1))
      throw new Error(UPLOAD_FAILED_TEXT)
    }
    assertProtocol(tag === PUMP_TAG.DATA || tag === PUMP_TAG.PART, `stream chunk of an unknown tag ${tag}`)
    return entry.frame
  }

  /** A read of the stream once its channel closed with nothing left queued: the end only if the reader cancelled. */
  private endOfClosed(error: Error | null): null {
    if (error) throw error
    if (!this.cancelled) throw new NetworkError('Channel closed before the end of its stream', true)
    return null
  }

  private wakeReader(): void {
    const wake = this.wake
    this.wake = null
    wake?.()
  }
}
