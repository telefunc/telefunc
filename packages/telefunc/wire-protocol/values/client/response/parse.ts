export { parseResponse }

import { parse } from '@brillout/json-serializer/parse'
import { assert, assertWarning } from '../../../../utils/assert.js'
import { isObject } from '../../../../utils/isObject.js'
import { isObjectOrFunction } from '../../../../utils/isObjectOrFunction.js'
import { Fifo } from '../../../../utils/Fifo.js'
import { unrefTimer } from '../../../../utils/unrefTimer.js'
import { createStreamingReviver } from './registry.js'
import type { StreamSource, ClientReviverContext, ReviverType, TypeContract } from '../../types.js'
import { setAbortController } from '../../../../client/abort.js'
import { setCloseHandlers, addExtraCloseHandlers, type CloseHandler } from '../../../../client/close.js'
import { makeAbortError, throwAbortError, throwBugError } from '../../../../client/remoteTelefunctionCall/errors.js'
import { InlineStreamReader } from './InlineStreamReader.js'
import { PendingValue, resolvePendingValues } from './PendingValue.js'
import { ClientChannel, type ConnectionOptions } from '../../../channel/client/ClientChannel.js'
import { ClientBroadcast } from '../../../channel/client/ClientBroadcast.js'
import { wrapProxy } from '../../../../utils/wrapProxy.js'
import { getGcRegistry } from '../../../../utils/GcRegistry.js'
import { ChannelStreamSource } from '../../ChannelStreamSource.js'
import { createReadableChunkStream } from '../../createReadableChunkStream.js'
import { readChunksToBytes } from '../../readChunksToBytes.js'
import { STREAMING_ERROR_TYPE } from '../../../constants.js'
import { textDecoder, ownIndexedPayload } from '../../../wire/envelope.js'

// ===== Types =====

type CallContext = {
  telefunctionName: string
  telefuncFilePath: string
  abortController: AbortController
  requestCloseHandlers: CloseHandler[]
  extensionResponseTypes: ReviverType<TypeContract, ClientReviverContext>[]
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
    const streamReader = new InlineStreamReader(reader, callContext, contentType.includes('text/event-stream'))
    const metaLen = await streamReader.readU32()
    const metaBytes = await streamReader.readExact(metaLen)
    const metaText = textDecoder.decode(metaBytes)
    return reviveResponse(metaText, callContext, connection, streamReader)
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
  const { extensionResponseTypes } = callContext
  const closeHandlers = new WeakMap<object, () => void>()

  const throwStreamError = (errorPayload: Record<string, unknown>): never => {
    if (errorPayload.type === STREAMING_ERROR_TYPE.ABORT && 'abortValue' in errorPayload) {
      throwAbortError(callContext.telefunctionName, callContext.telefuncFilePath, errorPayload.abortValue)
    }
    throwBugError()
  }

  const pendingValues: PendingValue<unknown>[] = []
  let demuxer: FrameDemuxer | undefined
  const context: ClientReviverContext = {
    createChannel(opts) {
      return new ClientChannel({
        channelId: opts.channelId,
        ack: opts.ack,
        maxFrameBytes: opts.maxFrameBytes,
        connection,
      })
    },
    createBroadcast(opts) {
      return new ClientBroadcast({
        channelId: opts.channelId,
        key: opts.key,
        lossy: opts.lossy,
        maxFrameBytes: opts.maxFrameBytes,
        connection,
      })
    },
    receiveStream(metadata) {
      if ('channelId' in metadata) {
        const channel = new ClientChannel({ channelId: metadata.channelId, connection })
        return ChannelStreamSource.create(channel, { throwError: throwStreamError })
      }
      assert(bodyStreamReader, 'Unexpected receiveStream call in non-streaming response')
      demuxer ??= new FrameDemuxer(bodyStreamReader, callContext.telefunctionName)
      return demuxer.create(metadata.__index)
    },
  }

  const allCloseHandlers = [...callContext.requestCloseHandlers]

  const reviver = createStreamingReviver(
    context,
    function handOut(revived) {
      const { value, abort, close, onEnd } = revived
      allCloseHandlers.push(close)
      callContext.abortController.signal.addEventListener(
        'abort',
        () => {
          abort(makeAbortError(undefined, callContext))
        },
        { once: true },
      )

      if (value instanceof PendingValue) {
        // Suppress unhandled-rejection noise if `parse()` throws before the pending values are awaited.
        value.promise.catch(() => {})
        pendingValues.push(value)
        return value
      }

      assert(isObjectOrFunction(value))
      const wrapper = wrapProxy(value)
      const forget = getGcRegistry().register(wrapper, close)
      // Forgotten at its value's end, as the value may keep what its wrapper returned, which keeps the wrapper.
      onEnd?.(forget)
      closeHandlers.set(wrapper, close)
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
    demuxer?.valuesHandedOut()
  } catch (err) {
    for (const close of allCloseHandlers) close()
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

type ChunkBuffer = { frames: Fifo<Uint8Array<ArrayBuffer>>; bytes: number }
type ChunkWaiter = { resolve: (chunk: Uint8Array<ArrayBuffer> | null) => void; reject: (err: unknown) => void }
type ConsumerStatus =
  | { kind: 'waiting'; waiter: ChunkWaiter }
  | { kind: 'buffered'; buffer: ChunkBuffer }
  | { kind: 'done'; buffer?: ChunkBuffer }
  | { kind: 'cancelled' }

type PausedPump = { kind: 'paused'; index: number; timer?: ReturnType<typeof setTimeout> }
type PumpState =
  | { kind: 'idle' }
  | { kind: 'reading' }
  | PausedPump
  | { kind: 'ended' }
  | { kind: 'failed'; error: unknown }

const IDLE_PUMP = { kind: 'idle' } as const
const READING_PUMP = { kind: 'reading' } as const
const DONE_CONSUMER = { kind: 'done' } as const
const CANCELLED_CONSUMER = { kind: 'cancelled' } as const

/** Demultiplexes one HTTP body. A full unread buffer pauses the pump once the caller has received its values. */
class FrameDemuxer {
  private static readonly MAX_BUFFER_BYTES_PER_INDEX = 1024 * 1024
  private readonly consumers = new Map<number, ConsumerStatus>()
  private pumpState: PumpState = IDLE_PUMP
  private waitingCount = 0
  private terminalCount = 0
  private totalConsumers = 0
  /** Before the caller receives its streams, it cannot drain one to make room for a file it is waiting for. */
  private canStopReading = false
  private warnedAboutStall = false

  constructor(
    private readonly streamReader: InlineStreamReader,
    private readonly telefunctionName: string,
  ) {}

  valuesHandedOut(): void {
    this.canStopReading = true
  }

  /** Drops one consumer's frames and resumes the pump if its buffer blocked the others. */
  cancelIndex(index: number): void {
    const consumer = this.consumers.get(index)
    if (consumer?.kind === 'cancelled') return
    if (consumer?.kind === 'done') {
      this.consumers.set(index, DONE_CONSUMER)
      return
    }
    this.consumers.set(index, CANCELLED_CONSUMER)
    this.terminalCount++
    if (consumer?.kind === 'waiting') {
      this.waitingCount--
      consumer.waiter.resolve(null)
      if (this.waitingCount === 0) this.clearStallTimer()
    }
    this.cancelUpstreamIfAllTerminal()
    this.resumeIfUnblocked(index)
    void this.ensureReading()
  }

  private cancelUpstreamIfAllTerminal(): void {
    if (this.terminalCount < this.totalConsumers) return
    for (const consumer of this.consumers.values()) {
      if (consumer.kind !== 'cancelled') continue
      this.streamReader.cancel()
      return
    }
  }

  async readNextChunkForIndex(index: number): Promise<Uint8Array<ArrayBuffer> | null> {
    const consumer = this.consumers.get(index)
    if (consumer?.kind === 'cancelled') return null
    const { pumpState } = this
    if (pumpState.kind === 'failed') throw pumpState.error

    if (consumer?.kind === 'buffered' || consumer?.kind === 'done') {
      const { buffer } = consumer
      const chunk = buffer?.frames.shift()
      if (buffer && chunk) {
        buffer.bytes -= chunk.byteLength
        this.resumeIfUnblocked(index)
        void this.ensureReading()
        return chunk
      }
      if (consumer.kind === 'done') return null
    }
    if (pumpState.kind === 'ended') return null

    return new Promise<Uint8Array<ArrayBuffer> | null>((resolve, reject) => {
      if (consumer?.kind !== 'waiting') this.waitingCount++
      this.consumers.set(index, { kind: 'waiting', waiter: { resolve, reject } })
      void this.ensureReading()
    })
  }

  create(index: number): StreamSource {
    this.totalConsumers++
    const readNextChunk = () => this.readNextChunkForIndex(index)
    const cancel = () => this.cancelIndex(index)
    const isCancelled = () => this.consumers.get(index)?.kind === 'cancelled'
    const readOwnedChunk = async () => {
      const chunk = await readNextChunk()
      return chunk && ownIndexedPayload(chunk)
    }
    return {
      readNextChunk,
      bytes: (opts) => readChunksToBytes(readNextChunk, isCancelled, opts),
      stream: (opts) =>
        createReadableChunkStream({ readNextChunk: readOwnedChunk, cancel, isCancelled, readOptions: opts }),
      cancel,
      // A paused pump cannot see the HTTP body reader's cancellation.
      abort: (abortError) => this.failWaiters(abortError),
    }
  }

  private async ensureReading(): Promise<void> {
    const { pumpState } = this
    if (pumpState.kind === 'paused') {
      this.warnIfStillStalledLater(pumpState)
      return
    }
    if (pumpState.kind !== 'idle' || this.waitingCount === 0) return
    this.pumpState = READING_PUMP
    try {
      while (this.waitingCount > 0) {
        const frame = await this.streamReader.readNextFrame()
        if (this.pumpState !== READING_PUMP) return
        if (frame === null) {
          this.pumpState = { kind: 'ended' }
          this.settleWaiters(({ resolve }) => resolve(null))
          return
        }
        if (this.dispatch(frame.index, frame.payload)) {
          const paused: PausedPump = { kind: 'paused', index: frame.index }
          this.pumpState = paused
          this.warnIfStillStalledLater(paused)
          return
        }
      }
    } catch (err) {
      this.failWaiters(err)
    } finally {
      if (this.pumpState === READING_PUMP) this.pumpState = IDLE_PUMP
    }
  }

  /** Returns whether the dispatched frame filled a buffer and stopped the pump. */
  private dispatch(index: number, payload: Uint8Array<ArrayBuffer>): boolean {
    const consumer = this.consumers.get(index)
    if (consumer?.kind === 'cancelled') return false
    const buffer = consumer?.kind === 'buffered' || consumer?.kind === 'done' ? consumer.buffer : undefined
    if (payload.length === 0) {
      if (consumer?.kind !== 'done') {
        this.consumers.set(index, buffer ? { kind: 'done', buffer } : DONE_CONSUMER)
        this.terminalCount++
      }
      this.cancelUpstreamIfAllTerminal()
      if (consumer?.kind === 'waiting') {
        this.waitingCount--
        consumer.waiter.resolve(null)
      }
      return false
    }
    if (consumer?.kind === 'waiting') {
      this.consumers.delete(index)
      this.waitingCount--
      consumer.waiter.resolve(payload)
      return false
    }
    const buffered = buffer ?? { frames: new Fifo<Uint8Array<ArrayBuffer>>(), bytes: 0 }
    if (!buffer) this.consumers.set(index, { kind: consumer?.kind === 'done' ? 'done' : 'buffered', buffer: buffered })
    buffered.frames.push(payload)
    buffered.bytes += payload.byteLength
    return this.canStopReading && buffered.bytes >= FrameDemuxer.MAX_BUFFER_BYTES_PER_INDEX
  }

  /** Keep the pump paused if an unfinished consumer still has a full buffer. */
  private resumeIfUnblocked(index: number): void {
    const { pumpState } = this
    if (pumpState.kind !== 'paused' || pumpState.index !== index) return
    for (const [other, consumer] of this.consumers) {
      if (consumer.kind !== 'buffered' || consumer.buffer.bytes < FrameDemuxer.MAX_BUFFER_BYTES_PER_INDEX) continue
      pumpState.index = other
      return
    }
    this.clearStallTimer()
    this.pumpState = IDLE_PUMP
  }

  private failWaiters(error: unknown): void {
    this.clearStallTimer()
    if (this.pumpState.kind !== 'failed') this.pumpState = { kind: 'failed', error }
    this.settleWaiters(({ reject }) => reject(error))
  }

  private settleWaiters(settle: (waiter: ChunkWaiter) => void): void {
    for (const [index, consumer] of this.consumers) {
      if (consumer.kind !== 'waiting') continue
      this.consumers.delete(index)
      settle(consumer.waiter)
    }
    this.waitingCount = 0
  }

  private warnIfStillStalledLater(pump: PausedPump): void {
    if (this.warnedAboutStall || pump.timer !== undefined || this.waitingCount === 0) return
    pump.timer = unrefTimer(
      setTimeout(() => {
        pump.timer = undefined
        this.warnedAboutStall = true
        assertWarning(
          false,
          `Reading what ${this.telefunctionName}() returned is waiting for a stream of it with 1 MiB unread: read all of the streams a call returned concurrently, or cancel the ones you don't want.`,
          { onlyOnce: false },
        )
      }, STALL_WARNING_MS),
    )
  }

  private clearStallTimer(): void {
    const { pumpState } = this
    if (pumpState.kind !== 'paused') return
    clearTimeout(pumpState.timer)
    pumpState.timer = undefined
  }
}
