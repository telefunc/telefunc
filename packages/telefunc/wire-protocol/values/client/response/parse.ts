export { parseResponse }

import { parse } from '@brillout/json-serializer/parse'
import { assert, assertWarning } from '../../../../utils/assert.js'
import { isObject } from '../../../../utils/isObject.js'
import { hasProp } from '../../../../utils/hasProp.js'
import { isObjectOrFunction } from '../../../../utils/isObjectOrFunction.js'
import { Fifo } from '../../../../utils/Fifo.js'
import { createDeferred, type Deferred } from '../../../../utils/createDeferred.js'
import { unrefTimer } from '../../../../utils/unrefTimer.js'
import { createStreamingReviver } from './registry.js'
import type { StreamSource, ClientReviverContext, ReviverType, TypeContract } from '../../types.js'
import { setAbortController } from '../../../../client/abort.js'
import type { LazyResponseTypes } from '../../../../client/extensions.js'
import { setCloseHandlers, addExtraCloseHandlers, type CloseHandler } from '../../../../client/close.js'
import { abortOnSignal, throwAbortError } from '../../../../client/remoteTelefunctionCall/errors.js'
import { InlineStreamReader } from './InlineStreamReader.js'
import { PendingValue, resolvePendingValues } from './PendingValue.js'
import { ClientChannel, type ConnectionOptions } from '../../../channel/client/ClientChannel.js'
import { ClientBroadcast } from '../../../channel/client/ClientBroadcast.js'
import { wrapProxy } from '../../../../utils/wrapProxy.js'
import { ChannelStreamSource } from '../../ChannelStreamSource.js'
import { createReadableChunkStream } from '../../createReadableChunkStream.js'
import { readChunksToBytes } from '../../readChunksToBytes.js'
import { throwStreamError } from '../../streamError.js'
import { textDecoder, ownIndexedPayload, concatAll } from '../../../wire/envelope.js'
import { PUMP_TAG } from '../../sendChunks.js'

// ===== Types =====

type CallContext = {
  telefunctionName: string
  telefuncFilePath: string
  abortController: AbortController
  requestCloseHandlers: CloseHandler[]
  retain?: () => () => void
  extensionResponseTypes: ReviverType<TypeContract, ClientReviverContext>[]
  extensionLazyResponseTypes: LazyResponseTypes[]
}

// ===== Public entry point =====

/** Single entry point for all response transports.
 *
 *  Detects the transport from response headers / body and delegates to
 *  the right reviver — the caller never needs to know which transport
 *  was used.
 *
 *  - `application/octet-stream` → HTTP binary stream
 *  - `text/event-stream`        → SSE stream
 *  - text                       → plain or channel-pump streaming */
async function parseResponse(
  response: Response,
  callContext: CallContext,
  connection: ConnectionOptions,
): Promise<unknown> {
  const contentType = response.headers.get('content-type') ?? ''
  const isStreaming = contentType.includes('application/octet-stream') || contentType.includes('text/event-stream')

  // HTTP streaming (binary / SSE)
  if (isStreaming) {
    assert(response.body)
    const reader = response.body.getReader() as ReadableStreamDefaultReader<Uint8Array<ArrayBuffer>>
    const streamReader = new InlineStreamReader(
      reader,
      callContext,
      contentType.includes('text/event-stream'),
      callContext.retain?.(),
    )
    try {
      const metaText = textDecoder.decode(await streamReader.readMetadata())
      return await reviveResponse(metaText, callContext, connection, streamReader)
    } catch (error) {
      await streamReader.cancel()
      throw error
    }
  }

  // Text response: plain or channel-pump streaming (each streaming value owns its own channel).
  const body = await response.text()
  return reviveResponse(body, callContext, connection, null)
}

// ===== Response revival =====

async function reviveResponse(
  body: string,
  callContext: CallContext,
  connection: ConnectionOptions,
  bodyStreamReader: InlineStreamReader | null,
): Promise<unknown> {
  const closeHandlers = new WeakMap<object, () => void>()

  const pendingValues: PendingValue<unknown>[] = []
  let demuxer: FrameDemuxer | undefined
  const createdChannels: ClientChannel<any, any>[] = []
  function track<Channel extends ClientChannel<any, any>>(channel: Channel): Channel {
    const release = callContext.retain?.()
    if (release) channel.onClose(release)
    createdChannels.push(channel)
    return channel
  }
  const context: ClientReviverContext = {
    shareLifecycle(child, owner) {
      const close = closeHandlers.get(owner)
      assert(close)
      closeHandlers.set(child, close)
    },
    createChannel(opts) {
      return track(
        new ClientChannel({
          channelId: opts.channelId,
          ack: opts.ack,
          maxFrameBytes: opts.maxFrameBytes,
          connection,
        }),
      )
    },
    createBroadcastChannel(opts) {
      return track(
        new ClientBroadcast({
          channelId: opts.channelId,
          key: opts.key,
          maxFrameBytes: opts.maxFrameBytes,
          connection,
        }),
      )
    },
    receiveStream(metadata) {
      if (hasProp(metadata, 'channelId')) {
        assert(hasProp(metadata, 'channelId', 'string'))
        const channel = track(new ClientChannel({ channelId: metadata.channelId, connection }))
        return new ChannelStreamSource(channel, {
          throwError: (payload) => throwStreamError(payload, callContext),
          isolated: connection.session.isolated,
        })
      }
      assert(hasProp(metadata, '__index', 'number'))
      assert(bodyStreamReader, 'Unexpected receiveStream call in non-streaming response')
      demuxer ??= new FrameDemuxer(bodyStreamReader, callContext.telefunctionName)
      return demuxer.create(metadata.__index)
    },
  }

  const allCloseHandlers = [...callContext.requestCloseHandlers]

  const extensionResponseTypes = [...callContext.extensionResponseTypes]
  for (const lazy of callContext.extensionLazyResponseTypes) {
    if (!body.includes(lazy.stem)) continue
    extensionResponseTypes.push(...(await lazy.load()))
    // Aborted during the load, before any revived value listens for it.
    if (callContext.abortController.signal.aborted) {
      throwAbortError(callContext.telefunctionName, callContext.telefuncFilePath, undefined)
    }
  }
  const reviver = createStreamingReviver(
    context,
    function handOut(revived) {
      const { value, abort, close, onEnd } = revived
      // An adopted value keeps exact identity and shares its tracked owner's lifecycle.
      if (isObjectOrFunction(value) && closeHandlers.has(value)) return value

      if (value instanceof PendingValue) {
        const forgetAbort = abortOnSignal(callContext.abortController.signal, abort, callContext)
        allCloseHandlers.push(close)
        void value.promise.then(forgetAbort, forgetAbort)
        pendingValues.push(value)
        return value
      }

      assert(isObjectOrFunction(value))
      const wrapper = wrapProxy(value)
      const forget = connection.session.gcRegistry.register(wrapper, close)
      const forgetAbort = abortOnSignal(
        callContext.abortController.signal,
        (error) => {
          forget()
          abort(error)
        },
        callContext,
      )
      const release = () => {
        forget()
        forgetAbort()
      }
      onEnd?.(release)
      const closeAndRelease = () => {
        release()
        return close()
      }
      allCloseHandlers.push(closeAndRelease)
      closeHandlers.set(wrapper, closeAndRelease)
      // This is what the user gets
      return wrapper
    },
    extensionResponseTypes,
  )

  let parsed: unknown
  try {
    parsed = parse(body, { reviver })
    if (pendingValues.length > 0) {
      parsed = await resolvePendingValues(parsed, pendingValues, (value) => closeHandlers.has(value))
    }
    if (demuxer) demuxer.valuesHandedOut()
    else if (bodyStreamReader) await bodyStreamReader.cancel()
  } catch (err) {
    await Promise.allSettled(allCloseHandlers.map(async (close) => close()))
    await Promise.allSettled(
      createdChannels.filter((channel) => !channel.isClosed).map(async (channel) => channel.close()),
    )
    throw err
  }
  if (!isObject(parsed)) return parsed

  const { ret } = parsed
  if (isObjectOrFunction(ret)) {
    setAbortController(ret, callContext.abortController)
    setCloseHandlers(ret, closeHandlers)
    addExtraCloseHandlers(ret, callContext.requestCloseHandlers)
  }

  return { ret }
}

// ===== Frame demultiplexer =====

/** How long code may wait behind another stream's full buffer before the page warns. Handling a chunk takes far less, and
 *  the wait only counts while nothing is being read, so a slow network doesn't count. */
const STALL_WARNING_MS = 5_000

/** Demultiplexes indexed frames from a single HTTP stream to multiple consumers.
 *
 *  Best-effort backpressure: stops reading when an idle consumer's buffer hits
 *  MAX_BUFFER_BYTES_PER_INDEX, resumes once that consumer drains or cancels. Active consumers (registered as
 *  waiters) receive frames via direct dispatch — zero buffering, zero delay.
 *
 *  Note: an index's buffer may briefly exceed MAX_BUFFER_BYTES_PER_INDEX. This happens when
 *  its consumer's read of one chunk restarts the read loop, and the next frame on the wire
 *  is for that same index. Each restart adds at most 1 frame of overshoot.
 *  This is the unavoidable cost of multiplexing over a single stream — we can't
 *  peek at the next frame's index without reading it.
 *
 *  Cancellation follows .tee() semantics: cancelling one consumer marks its index
 *  as cancelled and drops future frames for it. Other consumers continue normally.
 *  The upstream reader is released when every consumer is terminal, and cancelled if any cancelled. */
class FrameDemuxer {
  private static readonly MAX_BUFFER_BYTES_PER_INDEX = 1024 * 1024 // 1 MB
  private streamReader: InlineStreamReader
  private telefunctionName: string
  private pending = new Map<number, { frames: Fifo<Uint8Array<ArrayBuffer>>; bytes: number }>()
  /** The parts of each index's chunk not yet whole: its consumer gets the chunk whole, as from a stream's channel. */
  private parts = new Map<number, { chunks: Uint8Array<ArrayBuffer>[]; bytes: number }>()
  private indexWaiters = new Map<number, Deferred<Uint8Array<ArrayBuffer> | null>>()
  private reading = false
  /** The index whose unread buffer stopped reading; reading only restarts once that consumer drains or cancels. */
  private pausedByIndex: number | null = null
  private ended = false
  private streamError: { reason: unknown } | null = null
  private cancelledIndices = new Set<number>()
  private doneIndices = new Set<number>()
  private totalConsumers = 0
  private endCallbacks = new Map<number, () => void>()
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
    void this.finishUpstreamIfAllTerminal()
  }

  /** Cancel the given index. Follows .tee() semantics:
   *  drops its buffered/future frames, resolves any pending waiter with null. */
  async cancelIndex(index: number): Promise<void> {
    this.pending.delete(index)
    this.parts.delete(index)
    this.endIndex(index)
    if (!this.doneIndices.has(index)) this.cancelledIndices.add(index)

    const waiter = this.indexWaiters.get(index)
    if (waiter) {
      this.indexWaiters.delete(index)
      waiter.resolve(null)
      if (this.indexWaiters.size === 0) this.clearStallTimer()
    }
    const finished = this.finishUpstreamIfAllTerminal()
    this.resumeIfUnblocked(index)
    void this.ensureReading()
    await finished
  }

  private finishUpstreamIfAllTerminal(): Promise<void> | undefined {
    if (!this.canStopReading || this.cancelledIndices.size + this.doneIndices.size < this.totalConsumers) return
    if (this.cancelledIndices.size > 0) return this.streamReader.cancel()
    this.streamReader.releaseReader()
  }

  private endIndex(index: number): void {
    const callback = this.endCallbacks.get(index)
    this.endCallbacks.delete(index)
    callback?.()
  }

  async readNextChunkForIndex(index: number): Promise<Uint8Array<ArrayBuffer> | null> {
    if (this.cancelledIndices.has(index)) return null
    if (this.streamError) throw this.streamError.reason

    const pending = this.pending.get(index)
    const buffered = pending?.frames.shift()
    if (buffered !== undefined) {
      assert(pending)
      pending.bytes -= buffered.byteLength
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
    const readNextChunk = async () => {
      const chunk = await this.readNextChunkForIndex(index)
      if (chunk === null) this.endIndex(index)
      return chunk
    }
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
      onEnd: (callback) => {
        if (this.ended || this.streamError || this.cancelledIndices.has(index)) callback()
        else this.endCallbacks.set(index, callback)
      },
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
      this.failWaiters(err)
    } finally {
      this.reading = false
    }
  }

  /** The response ended: every waiting index ends too. */
  private endAll(): void {
    this.ended = true
    this.parts.clear()
    for (const [, w] of this.indexWaiters) w.resolve(null)
    this.indexWaiters.clear()
    for (const index of this.endCallbacks.keys()) this.endIndex(index)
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
      void this.finishUpstreamIfAllTerminal()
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
    let pending = this.pending.get(index)
    if (!pending) {
      pending = { frames: new Fifo(), bytes: 0 }
      this.pending.set(index, pending)
    }
    pending.frames.push(payload)
    pending.bytes += payload.byteLength
    return this.pauseIfFull(index)
  }

  /** Per-index backpressure: stops reading once an index no consumer waits on holds 1 MiB unread, parts included. */
  private pauseIfFull(index: number): boolean {
    if (!this.canStopReading || !this.isFull(index)) return false
    this.pausedByIndex = index
    return true
  }

  private isFull(index: number): boolean {
    if (this.doneIndices.has(index) || this.indexWaiters.has(index)) return false
    const unread = (this.pending.get(index)?.bytes ?? 0) + (this.parts.get(index)?.bytes ?? 0)
    return unread >= FrameDemuxer.MAX_BUFFER_BYTES_PER_INDEX
  }

  /** Lifts the pause once its index drained below the cap or is waited on, unless another index is still full. */
  private resumeIfUnblocked(index: number): void {
    if (this.pausedByIndex !== index) return
    this.pausedByIndex = null
    for (const other of [...this.pending.keys(), ...this.parts.keys()]) {
      if (!this.isFull(other)) continue
      this.pausedByIndex = other
      return
    }
  }

  private failWaiters(err: unknown): void {
    this.clearStallTimer()
    this.streamError ??= { reason: err }
    this.parts.clear()
    this.pending.clear()
    for (const index of this.endCallbacks.keys()) this.endIndex(index)
    void this.streamReader.cancel()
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
