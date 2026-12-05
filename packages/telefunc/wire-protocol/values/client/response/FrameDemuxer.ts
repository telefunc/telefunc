export { FrameDemuxer }

import { assert, assertWarning } from '../../../../utils/assert.js'
import { Fifo } from '../../../../utils/Fifo.js'
import { createDeferred, type Deferred } from '../../../../utils/createDeferred.js'
import { unrefTimer } from '../../../../utils/unrefTimer.js'
import type { StreamSource } from '../../types.js'
import type { InlineStreamReader } from './InlineStreamReader.js'
import { createReadableChunkStream } from '../../createReadableChunkStream.js'
import { readChunksToBytes } from '../../readChunksToBytes.js'
import { concatAll, ownIndexedPayload } from '../../../wire/envelope.js'
import { PUMP_TAG } from '../../sendChunks.js'

/** How long code may wait behind another stream's full buffer before the page warns. Handling a chunk takes far less, and
 *  the wait only counts while nothing is being read, so a slow network doesn't count. */
const STALL_WARNING_MS = 5_000
const NO_STREAM_ERROR = Symbol()

/** Demultiplexes indexed frames from a single HTTP stream to multiple consumers.
 *
 *  Best-effort backpressure, once the call's values are handed out: stops reading when an idle consumer's buffer hits
 *  MAX_BUFFER_BYTES_PER_INDEX, resumes once that consumer drains or cancels. Before then, the page can't read a stream
 *  yet, so reading goes on past the cap: the call's returned Files and Blobs can't otherwise arrive. Active consumers
 *  (registered as waiters) receive frames via direct dispatch — zero buffering, zero delay.
 *
 *  Note: an index's buffer may briefly exceed MAX_BUFFER_BYTES_PER_INDEX. This happens when
 *  its consumer's read of one chunk restarts the read loop, and the next frame on the wire
 *  is for that same index. Each restart adds at most 1 frame of overshoot.
 *  This is the unavoidable cost of multiplexing over a single stream — we can't
 *  peek at the next frame's index without reading it.
 *
 *  Cancellation follows .tee() semantics: cancelling one consumer marks its index
 *  as cancelled and drops future frames for it. Other consumers continue normally.
 *  Once every consumer is terminal, the upstream reader is cancelled if one cancelled, else released. */
class FrameDemuxer {
  private static readonly MAX_BUFFER_BYTES_PER_INDEX = 1024 * 1024 // 1 MiB
  private streamReader: InlineStreamReader
  private telefunctionName: string
  private bufferedByIndex = new Map<number, { frames: Fifo<Uint8Array<ArrayBuffer>>; bytes: number }>()
  /** The parts of each index's chunk not yet whole: its consumer gets the chunk whole, as from a stream's channel. */
  private parts = new Map<number, { chunks: Uint8Array<ArrayBuffer>[]; bytes: number }>()
  private indexWaiters = new Map<number, Deferred<Uint8Array<ArrayBuffer> | null>>()
  private reading = false
  /** The index whose unread buffer stopped reading; reading only restarts once that consumer drains or cancels. */
  private pausedByIndex: number | null = null
  private ended = false
  private streamError: unknown = NO_STREAM_ERROR
  private cancelledIndices = new Set<number>()
  private doneIndices = new Set<number>()
  private totalConsumers = 0
  /** Until the page has what the call returned, it can't read a stream to make way for a file the call waits for. */
  private canStopReading = false
  /** The stall warning's timer, while reading stopped with a consumer waiting; `'warned'` once it warned. */
  private stallWarning: ReturnType<typeof setTimeout> | 'warned' | undefined

  constructor(streamReader: InlineStreamReader, telefunctionName: string) {
    this.streamReader = streamReader
    this.telefunctionName = telefunctionName
  }

  valuesHandedOut(): void {
    this.canStopReading = true
    this.endUpstreamIfAllTerminal()
  }

  /** Cancel the given index. Follows .tee() semantics:
   *  drops its buffered/future frames, resolves any pending waiter with null. */
  private cancelIndex(index: number): void {
    if (this.cancelledIndices.has(index)) return
    // Drop buffered frames for this index. A finished one isn't counted as cancelled too: counted twice, it would cancel
    // the body under a stream still being read.
    this.bufferedByIndex.delete(index)
    this.parts.delete(index)
    if (this.doneIndices.has(index)) return
    this.cancelledIndices.add(index)
    // Resolve any pending waiter with null (stream ended for this consumer)
    const waiter = this.indexWaiters.get(index)
    if (waiter) {
      this.indexWaiters.delete(index)
      waiter.resolve(null)
      // With no one left waiting, no warning is due.
      if (this.indexWaiters.size === 0) this.clearStallTimer()
    }
    this.endUpstreamIfAllTerminal()
    // Reading may have stopped on this index's buffer, with another consumer waiting behind it.
    this.resumeIfUnblocked(index)
    this.ensureReading()
  }

  private endUpstreamIfAllTerminal(): void {
    // A reviver still to run may yet read a stream of the body.
    if (!this.canStopReading) return
    if (this.cancelledIndices.size + this.doneIndices.size < this.totalConsumers) return
    if (this.cancelledIndices.size > 0) this.streamReader.cancel()
    else this.streamReader.release()
  }

  private async readNextChunkForIndex(index: number): Promise<Uint8Array<ArrayBuffer> | null> {
    if (this.cancelledIndices.has(index)) return null
    if (this.streamError !== NO_STREAM_ERROR) throw this.streamError

    const buffer = this.bufferedByIndex.get(index)
    const buffered = buffer?.frames.shift()
    if (buffered !== undefined) {
      assert(buffer)
      buffer.bytes -= buffered.byteLength
      this.resumeIfUnblocked(index)
      this.ensureReading()
      return buffered
    }
    if (this.doneIndices.has(index)) return null
    if (this.ended) return null

    const waiter = createDeferred<Uint8Array<ArrayBuffer> | null>()
    this.indexWaiters.set(index, waiter)
    // Reading may have stopped on this index's unfinished chunk, which a waiting consumer assembles past the cap.
    this.resumeIfUnblocked(index)
    this.ensureReading()
    return waiter.promise
  }

  create(index: number): StreamSource {
    this.totalConsumers++
    const readNextChunk = () => this.readNextChunkForIndex(index)
    const cancel = () => this.cancelIndex(index)
    const isCancelled = () => this.cancelledIndices.has(index)
    const readOwnedChunk = async () => {
      const chunk = await readNextChunk()
      return chunk && ownIndexedPayload(chunk)
    }
    return {
      readNextChunk,
      bytes: (opts) => readChunksToBytes(readNextChunk, isCancelled, opts),
      // Pulls only as the consumer reads, so a waiting index is one the app reads and an unread one counts toward the cap.
      stream: (opts) =>
        createReadableChunkStream({
          readNextChunk: readOwnedChunk,
          cancel,
          isCancelled,
          readOptions: opts,
          highWaterMark: 0,
        }),
      cancel,
      // Inline streams abort via HTTP body reader cancellation, which reading that has stopped doesn't see.
      abort: (abortError) => this.failWaiters(abortError),
    }
  }

  private async ensureReading() {
    if (this.reading) return
    // Reading may have stopped while no consumer waited, so no warning is on its way for this one.
    if (this.pausedByIndex !== null) {
      if (this.stallWarning === undefined) this.warnIfStillStalledLater()
      return
    }
    this.reading = true
    this.clearStallTimer()
    try {
      while (this.indexWaiters.size > 0) {
        const frame = await this.streamReader.readNextFrame()
        if (frame === null) return this.endAll()
        if (this.dispatch(frame)) return this.warnIfStillStalledLater()
      }
    } catch (err) {
      this.streamReader.cancel()
      this.failWaiters(err)
    } finally {
      this.reading = false
    }
  }

  /** The response ended: every waiting index ends too. */
  private endAll(): void {
    this.ended = true
    this.parts.clear()
    this.streamReader.release()
    for (const [, w] of this.indexWaiters) w.resolve(null)
    this.indexWaiters.clear()
  }

  /** Hands a frame to its index's waiter or buffer; returns whether reading stops till that index's consumer drains. */
  private dispatch({ tag, index, payload }: { tag: number; index: number; payload: Uint8Array<ArrayBuffer> }): boolean {
    // Drop frames for cancelled indices
    if (this.cancelledIndices.has(index)) return false
    if (tag === PUMP_TAG.PART) {
      let parts = this.parts.get(index)
      if (!parts) {
        parts = { chunks: [], bytes: 0 }
        this.parts.set(index, parts)
      }
      parts.chunks.push(payload)
      parts.bytes += payload.byteLength
      return this.pauseIfFull(index)
    }
    const waiter = this.indexWaiters.get(index)
    if (tag === PUMP_TAG.END) {
      this.doneIndices.add(index)
      this.endUpstreamIfAllTerminal()
      if (waiter) {
        this.indexWaiters.delete(index)
        waiter.resolve(null)
      }
      return false
    }
    const parts = this.parts.get(index)
    if (parts) {
      this.parts.delete(index)
      parts.chunks.push(payload)
      payload = concatAll(parts.chunks)
    }
    // Direct dispatch — no buffering, no delay
    if (waiter) {
      this.indexWaiters.delete(index)
      waiter.resolve(payload)
      return false
    }
    // No consumer waiting — buffer it
    let buffer = this.bufferedByIndex.get(index)
    if (!buffer) {
      buffer = { frames: new Fifo(), bytes: 0 }
      this.bufferedByIndex.set(index, buffer)
    }
    buffer.frames.push(payload)
    buffer.bytes += payload.byteLength
    return this.pauseIfFull(index)
  }

  /** Per-index backpressure, once the call's values are handed out: stops reading when an index no consumer waits on
   *  holds 1 MiB unread, parts included. */
  private pauseIfFull(index: number): boolean {
    if (!this.canStopReading || !this.isFull(index)) return false
    this.pausedByIndex = index
    return true
  }

  private isFull(index: number): boolean {
    if (this.doneIndices.has(index) || this.indexWaiters.has(index)) return false
    const unread = (this.bufferedByIndex.get(index)?.bytes ?? 0) + (this.parts.get(index)?.bytes ?? 0)
    return unread >= FrameDemuxer.MAX_BUFFER_BYTES_PER_INDEX
  }

  /** Lifts the pause once its index drained below the cap or is waited on, unless another index is still full. */
  private resumeIfUnblocked(index: number): void {
    if (this.pausedByIndex !== index) return
    this.pausedByIndex = null
    for (const other of [...this.bufferedByIndex.keys(), ...this.parts.keys()]) {
      if (!this.isFull(other)) continue
      this.pausedByIndex = other
      return
    }
  }

  private failWaiters(err: unknown): void {
    this.clearStallTimer()
    if (this.streamError === NO_STREAM_ERROR) this.streamError = err
    this.parts.clear()
    for (const [, w] of this.indexWaiters) w.reject(err)
    this.indexWaiters.clear()
  }

  /** Reading stopped with a consumer waiting: the next read restarts it, which clears this. */
  private warnIfStillStalledLater(): void {
    if (this.stallWarning === 'warned' || this.indexWaiters.size === 0) return
    this.stallWarning = unrefTimer(setTimeout(() => this.warnStalled(), STALL_WARNING_MS))
  }

  private clearStallTimer(): void {
    if (this.stallWarning === 'warned') return
    clearTimeout(this.stallWarning)
    this.stallWarning = undefined
  }

  private warnStalled(): void {
    this.stallWarning = 'warned'
    assertWarning(
      false,
      `Reading what ${this.telefunctionName}() returned is waiting for a stream of it with 1 MiB unread: read all of the streams a call returned concurrently, or cancel the ones you don't want.`,
      { onlyOnce: false },
    )
  }
}
