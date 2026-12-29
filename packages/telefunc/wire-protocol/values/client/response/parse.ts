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
import { ConnectionError } from '../../../../client/ConnectionError.js'
import type { LazyResponseTypes } from '../../../../client/extensions.js'
import { setCloseHandlers, addCloseHandlers, shareCloseHandlers, type CloseHandler } from '../../../../client/close.js'
import { CallAbort } from '../../../../client/remoteTelefunctionCall/CallAbort.js'
import { ownValue } from '../../ownValue.js'
import { InlineStreamReader } from './InlineStreamReader.js'
import { PendingValue, resolvePendingValues } from './PendingValue.js'
import { ClientChannel } from '../../../channel/client/ClientChannel.js'
import type { ClientConnectionOptions } from '../../../channel/client/ClientConnection.js'
import { ClientBroadcast } from '../../../channel/client/ClientBroadcast.js'
import { tetherResolved, wrapProxy } from '../../../../utils/wrapProxy.js'
import { isPendingCall } from '../../../../utils/isAsyncGenerator.js'
import { ChannelStreamSource } from '../../ChannelStreamSource.js'
import { createReadableChunkStream } from '../../createReadableChunkStream.js'
import { readChunksToBytes } from '../../readChunksToBytes.js'
import { throwStreamError } from '../../streamError.js'
import { textDecoder, ownIndexedPayload, concatAll } from '../../../wire/envelope.js'
import { PUMP_TAG } from '../../sendChunks.js'

// ===== Types =====

type CallContext = {
  telefunctionName: string
  telefuncFilePath?: string
  abort: CallAbort
  requestCloseHandlers: CloseHandler[]
  /** An argument, such as a callback or a stream, sends or receives through a channel. */
  usesChannels: boolean
  extensionResponseTypes: ReviverType<TypeContract, ClientReviverContext>[]
  extensionLazyResponseTypes: LazyResponseTypes[]
  callAgain: ClientReviverContext['callAgain']
}

type HandOut = Parameters<typeof createStreamingReviver>[1]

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
  connection: ClientConnectionOptions,
): Promise<unknown> {
  const contentType = response.headers.get('content-type') ?? ''
  const isStreaming = contentType.includes('application/octet-stream') || contentType.includes('text/event-stream')

  let body: string
  let streamReader: InlineStreamReader | null = null
  try {
    if (isStreaming) {
      // HTTP streaming (binary / SSE)
      assert(response.body)
      const reader = response.body.getReader() as ReadableStreamDefaultReader<Uint8Array<ArrayBuffer>>
      streamReader = new InlineStreamReader(reader, callContext, contentType.includes('text/event-stream'))
      body = textDecoder.decode(await streamReader.readMetadata())
    } else {
      // Text response: plain or channel-pump streaming (each streaming value owns its own channel).
      body = await readText(response, callContext.abort)
    }
  } catch (err) {
    for (const close of callContext.requestCloseHandlers) void close()
    throw err
  }
  const { value, isLive } = await revive(body, callContext, connection, streamReader)
  if (!isObject(value)) return value
  const { ret } = value
  if (isLive) markLive(ret, callContext)
  return { ret }
}

/** Outside of `revive()`, whose scope keeps the arguments of the call: a page holds what it returns as long as the
 *  function whose answers it revives. */
function answerReviver(
  { telefunctionName, telefuncFilePath, abort, extensionResponseTypes, extensionLazyResponseTypes }: CallContext,
  connection: ClientConnectionOptions,
): ClientReviverContext['reviveAnswer'] {
  const { id } = abort
  return (answer, { callAgain, signal }) => {
    const abort = new CallAbort(id, signal)
    const callContext = {
      telefunctionName,
      telefuncFilePath,
      abort,
      requestCloseHandlers: [],
      usesChannels: false,
      extensionResponseTypes,
      extensionLazyResponseTypes,
      callAgain,
    }
    const revived = parseAnswer(answer, callContext, connection)
    // Until it answers, only `signal` can abort the call.
    if (!signal) return revived
    return abort.race(revived)
  }
}

/** What a function of a response answers. An answer that comes after its call aborted ends as it is revived. */
async function parseAnswer(
  answer: Promise<string>,
  callContext: CallContext,
  connection: ClientConnectionOptions,
): Promise<unknown> {
  const { value, isLive } = await revive(await answer, callContext, connection, null)
  if (isLive) markLive(value, callContext)
  return value
}

/** `abort()` and `close()` take the value a call returned, and a spread of it. Data alone stays unmarked: a mark would
 *  make `toEqual()` fail. */
function markLive(ret: unknown, { abort, requestCloseHandlers }: CallContext): void {
  if (!isObjectOrFunction(ret)) return
  setAbortController(ret, abort.controller)
  addCloseHandlers(ret, requestCloseHandlers)
}

async function readText(response: Response, abort: CallAbort): Promise<string> {
  try {
    return await response.text()
  } catch {
    if (abort.signal.aborted) return await abort.rejectCall()
    // The connection was lost during the download.
    throw new ConnectionError()
  }
}

// ===== Response revival =====

async function revive(
  body: string,
  callContext: CallContext,
  connection: ClientConnectionOptions,
  bodyStreamReader: InlineStreamReader | null,
): Promise<{ value: unknown; isLive: boolean }> {
  let isLive = callContext.usesChannels
  /** What this response handed out: the page can have the same object from an earlier one. */
  const handedOutHere = new WeakSet<object>()

  const pendingValues: PendingValue<unknown>[] = []
  let demuxer: FrameDemuxer | undefined
  const context: ClientReviverContext = {
    shareLifecycle(child, owner) {
      shareCloseHandlers(child, owner)
      handedOutHere.add(child)
    },
    createChannel(opts) {
      return new ClientChannel({
        channelId: opts.channelId,
        ack: opts.ack,
        maxFrameBytes: opts.maxFrameBytes,
        parseAnswer: opts.parseAnswer,
        connection,
      })
    },
    createBroadcastChannel(opts) {
      return new ClientBroadcast({
        channelId: opts.channelId,
        key: opts.key,
        maxFrameBytes: opts.maxFrameBytes,
        connection,
      })
    },
    receiveStream(metadata) {
      if (hasProp(metadata, 'channelId')) {
        assert(hasProp(metadata, 'channelId', 'string'))
        const channel = new ClientChannel({ channelId: metadata.channelId, connection })
        return new ChannelStreamSource(channel, { throwError: (payload) => throwStreamError(payload, callContext) })
      }
      assert(hasProp(metadata, '__index', 'number'))
      assert(bodyStreamReader, 'Unexpected receiveStream call in non-streaming response')
      demuxer ??= new FrameDemuxer(bodyStreamReader, callContext.telefunctionName)
      return demuxer.create(metadata.__index)
    },
    callAgain: callContext.callAgain,
    reviveAnswer: answerReviver(callContext, connection),
  }

  const allCloseHandlers = [...callContext.requestCloseHandlers]
  const handOut: HandOut = (revived) => {
    const { value, unwrapped, abort, close, closeCall, onEnd } = revived
    // An adopted value keeps exact identity and shares its tracked owner's lifecycle.
    if (isObjectOrFunction(value) && handedOutHere.has(value)) return value
    allCloseHandlers.push(close)

    if (value instanceof PendingValue) {
      const forgetAbort = callContext.abort.onAbort(abort)
      // Settled, it has nothing left to abort. (Handling its rejection also suppresses unhandled-rejection noise if
      //  `parse()` throws before the pending values are awaited.)
      value.promise.then(forgetAbort, forgetAbort)
      pendingValues.push(value)
      return value
    }

    assert(isObjectOrFunction(value))
    isLive = true
    let handedOut = value
    if (!unwrapped) handedOut = wrapProxy(value)
    // A call's promise may resolve to a generator, which `close()` ends once the wrapper is collected
    if (isPendingCall(value)) tetherResolved(value, handedOut)
    const owner = { abort: callContext.abort, gcRegistry: connection.session.gcRegistry }
    ownValue(handedOut, { close, abort, onEnd }, owner)
    setCloseHandlers(handedOut, [closeCall ?? close])
    handedOutHere.add(handedOut)
    // This is what the user gets
    return handedOut
  }

  let parsed: unknown
  try {
    const extensionResponseTypes = await loadResponseTypes(body, callContext)
    const reviver = createStreamingReviver(context, handOut, extensionResponseTypes)
    parsed = parse(body, { reviver })
    if (pendingValues.length > 0) {
      parsed = await resolvePendingValues(parsed, pendingValues)
    }
    demuxer?.valuesHandedOut()
  } catch (err) {
    bodyStreamReader?.cancel()
    for (const close of allCloseHandlers) close()
    throw err
  }
  return { value: parsed, isLive }
}

/** The extensions' response types, with those of each lazy extension whose
 *  stem the body names, loaded in order. */
async function loadResponseTypes(
  body: string,
  callContext: CallContext,
): Promise<ReviverType<TypeContract, ClientReviverContext>[]> {
  const types = [...callContext.extensionResponseTypes]
  for (const lazy of callContext.extensionLazyResponseTypes) {
    if (!body.includes(lazy.stem)) continue
    types.push(...(await callContext.abort.race(lazy.load())))
  }
  return types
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
 *  The upstream reader is cancelled once every consumer is terminal and at least one cancelled. */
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
  }

  /** Cancel the given index. Follows .tee() semantics:
   *  drops its buffered/future frames, resolves any pending waiter with null. */
  cancelIndex(index: number): void {
    if (this.cancelledIndices.has(index)) return
    // Drop buffered frames for this index. A finished one isn't counted as cancelled too: counted twice, it would cancel
    // the body under a stream still being read.
    this.pending.delete(index)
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
    this.cancelUpstreamIfAllTerminal()
    // Reading may have stopped on this index's buffer, with another consumer waiting behind it.
    this.resumeIfUnblocked(index)
    this.ensureReading()
  }

  private cancelUpstreamIfAllTerminal(): void {
    if (this.cancelledIndices.size > 0 && this.cancelledIndices.size + this.doneIndices.size >= this.totalConsumers) {
      this.streamReader.cancel()
    }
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
      this.cancelUpstreamIfAllTerminal()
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
