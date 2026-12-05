export { FrameReader, OversizeFrameError, ReadableChunks, StreamTruncatedError, letGoAfter }
export type { ChunkSource }

import type { Readable } from 'node:stream'
import { markErrorClass } from '../../shared/markErrorClass.js'
import { assert } from '../../utils/assert.js'
import { unrefTimer } from '../../utils/unrefTimer.js'
import { concatAll, decodeU32 } from './envelope.js'
import { releaseOrCancel } from '../../workarounds/workerdReaderReleaseLock.js'

/** Shared sentinel — avoids zero-length subarray views that pin large ArrayBuffers. */
const EMPTY = new Uint8Array(0)

/** What the reader reads the body through: a Web body's reader, or a Node body's chunks (`ReadableChunks`). `letGo`
 *  reads no more of the body, and does nothing more where called again: it hands the body back to its owner, or cancels
 *  it where the runtime keeps the reader's lock (workerd). The reader lets go of it at its end or its failed read too. */
type ChunkSource = {
  next(): Promise<IteratorResult<Uint8Array<ArrayBuffer>>>
  letGo(): void
}

/** A length-prefixed chunk says it is over the reader's limit. `head`: as much of the chunk's start as the reader was
 *  asked to read of it, so that the caller can say whose it was. */
class OversizeFrameError extends Error {
  readonly head: Uint8Array<ArrayBuffer>
  constructor(head: Uint8Array<ArrayBuffer> = EMPTY) {
    super()
    this.head = head
  }
}

markErrorClass(OversizeFrameError, 'OversizeFrameError')

/** Who stopped the request body short: its client, which left (also where a read failed and nothing says why, which a
 *  Web runtime's body does as its client leaves); the body itself, which ended mid-frame; or the server, which answered
 *  or let it go before reading it to its end. */
type StoppedBy = 'client' | 'body' | 'server'

const STOPPED_BY: Record<StoppedBy, string> = {
  client: 'The client disconnected before the end of the request body',
  body: 'The request body ended before its end',
  server: 'The server answered before reading the request body to its end',
}

/** The request body stopped short. Typed so error sinks discriminate an expected truncation from a real server bug by
 *  class, not message text; the message says who stopped it. */
class StreamTruncatedError extends Error {
  readonly by: StoppedBy
  constructor(by: StoppedBy, options?: ErrorOptions) {
    super(STOPPED_BY[by], options)
    this.by = by
  }
}

markErrorClass(StreamTruncatedError, 'StreamTruncatedError')

/** `draining`: reads stopped (`stopped` says why) while the rest of the body is read and discarded, so the host can
 *  reuse the connection. `released`: the source is let go. */
type ReadState =
  | { tag: 'reading' }
  | { tag: 'draining'; stopped: StreamTruncatedError }
  | { tag: 'released'; stopped: StreamTruncatedError }

/** Reads length-prefixed frames from a Web or Node request body. */
class FrameReader {
  private readonly source: ChunkSource
  private buffer: Uint8Array<ArrayBuffer> = EMPTY
  /** The parts a read has collected, which can be released while the source is still reading. */
  private collected: Uint8Array<ArrayBuffer>[] = []
  private state: ReadState = { tag: 'reading' }
  /** The source's read under way. */
  private reading: Promise<IteratorResult<Uint8Array<ArrayBuffer>>> | null = null
  private drained: Promise<void> | null = null
  /** Called for each chunk the source yields. */
  onBytes?: () => void
  /** Called once the source ends, read to its end. */
  onEnd?: () => void

  constructor(source: ReadableStream<Uint8Array<ArrayBuffer>> | Readable) {
    if (source instanceof ReadableStream) {
      const reader = source.getReader()
      this.source = {
        next: () => reader.read(),
        letGo: () => releaseOrCancel(reader),
      }
    } else {
      // Read directly: Node's web streams cost more per chunk than its `Readable` (`serve/node.ts`'s request body).
      this.source = new ReadableChunks(source)
    }
  }

  get stopReason(): 'open' | 'eof' | 'error' | 'released' {
    const { state } = this
    if (state.tag === 'reading') return 'open'
    switch (state.stopped.by) {
      case 'body':
        return 'eof'
      case 'client':
        return 'error'
      case 'server':
        return 'released'
    }
  }

  /** Ends pending and future reads, releasing the Web reader or handing the Node body back without reading further. */
  letGo(): void {
    this.clearBuffer()
    this.release(() => new StreamTruncatedError('server'))
  }

  /** Reads a length-prefixed frame, or returns null if reading stops before it starts. Oversize frames throw with up to `headBytes` bytes of payload. */
  async readFrame(maxBytes: number, headBytes = 0) {
    const lengthBytes = await this.readExactOrNull(4)
    if (!lengthBytes) return null
    const length = decodeU32(lengthBytes)
    if (length > maxBytes) throw new OversizeFrameError(await this.readExact(Math.min(headBytes, length)))
    return this.readExact(length)
  }

  /** Stop an outstanding read when the adapter knows that the client left. */
  leftByClient(reason: unknown): void {
    if (this.released) return
    this.clearBuffer()
    this.release(() => new StreamTruncatedError('client', { cause: reason }))
  }

  /** Discards the remainder without retaining it, so the host can reuse the connection. */
  discardRest(by: 'client' | 'server'): Promise<void> {
    if (this.state.tag === 'reading') this.state = { tag: 'draining', stopped: new StreamTruncatedError(by) }
    this.clearBuffer()
    return (this.drained ??= this.drain())
  }

  private async drain(): Promise<void> {
    // The drain takes over after the consumer's pending source read settles.
    if (this.reading !== null) await this.reading.catch(() => {})
    while ((await this.readChunk()) !== null) {
      // Discard each chunk as it arrives.
    }
  }

  private get released(): boolean {
    return this.state.tag === 'released'
  }

  /** Lets go of the source. A reader that hasn't stopped yet stops with `cause`. */
  private release(cause: () => StreamTruncatedError): void {
    const { state } = this
    if (state.tag === 'released') return
    this.state = { tag: 'released', stopped: state.tag === 'reading' ? cause() : state.stopped }
    this.onBytes = undefined
    this.onEnd = undefined
    this.source.letGo()
  }

  private clearBuffer(): void {
    this.buffer = EMPTY
    this.collected.length = 0
  }

  /** Pulls a chunk from the source, buffering any bytes beyond `max`. */
  async pullBytes(max = Infinity): Promise<Uint8Array<ArrayBuffer> | null> {
    if (this.state.tag !== 'reading') return null
    const chunk = await this.readChunk()
    if (chunk === null || this.state.tag !== 'reading') return null
    if (chunk.length <= max) return chunk
    this.buffer = chunk
    return this.takeBuffered(max)
  }

  private async readChunk(): Promise<Uint8Array<ArrayBuffer> | null> {
    if (this.released) return null
    try {
      this.reading = this.source.next()
      const { value, done } = await this.reading
      if (this.released) return null
      if (!done) {
        this.onBytes?.()
        return value
      }
      const onEnd = this.onEnd
      this.release(() => new StreamTruncatedError('body'))
      onEnd?.()
      return null
    } catch (error) {
      this.release(() => new StreamTruncatedError('client', { cause: error }))
      return null
    } finally {
      this.reading = null
    }
  }

  /** The cause of a short read, with the runtime's error where a read failed. */
  truncation(): StreamTruncatedError {
    const { state } = this
    assert(state.tag !== 'reading')
    return state.stopped
  }

  /** Take up to `max` bytes from the internal buffer, or null if empty. */
  takeBuffered(max: number) {
    const bytes = this.buffer
    if (bytes.length === 0) return null
    if (bytes.length <= max) {
      this.buffer = EMPTY
      return bytes
    }
    this.buffer = bytes.subarray(max)
    return bytes.subarray(0, max)
  }

  /** Skips exactly `n` bytes. Throws if the body stops short. */
  async skipBytes(n: number): Promise<void> {
    let remaining = n - (this.takeBuffered(n)?.length ?? 0)
    while (remaining > 0) {
      const chunk = await this.pullBytes()
      if (chunk === null || this.state.tag !== 'reading') throw this.truncation()
      remaining -= chunk.length
      if (remaining < 0) this.buffer = chunk.subarray(chunk.length + remaining)
    }
  }

  /** Reads exactly `n` bytes. Throws if the body stops short. */
  private async readExact(n: number) {
    if (this.buffer.length < n) {
      this.collected = this.buffer.length > 0 ? [this.buffer] : []
      let length = this.buffer.length
      try {
        while (length < n) {
          const chunk = await this.pullBytes()
          if (chunk === null || this.state.tag !== 'reading') throw this.truncation()
          this.collected.push(chunk)
          length += chunk.length
        }
        // One part is the one chunk read, with nothing buffered before it.
        const [only] = this.collected
        assert(only !== undefined)
        this.buffer = this.collected.length === 1 ? only : concatAll(this.collected)
      } finally {
        this.collected = []
      }
    }
    return this.takeBuffered(n) ?? EMPTY
  }

  /** Reads exactly `n` bytes, or returns null if no bytes were read. */
  private async readExactOrNull(n: number) {
    while (this.buffer.length === 0) {
      const chunk = await this.pullBytes()
      if (chunk === null || this.state.tag !== 'reading') return null
      this.buffer = chunk
    }
    return this.readExact(n)
  }
}

function letGoAfter(bodies: Iterable<{ discardRest(by: 'server'): Promise<void>; letGo(): void }>, ms: number): void {
  for (const body of bodies) body.discardRest('server').catch(() => {})
  unrefTimer(
    setTimeout(() => {
      for (const body of bodies) body.letGo()
    }, ms),
  )
}

const DONE: IteratorReturnResult<undefined> = { done: true, value: undefined }
const ENDED = { failed: false } as const

/** A Node `Readable`'s chunks: what `read()` gives at each `'readable'`, to `'end'`, or failing at `'error'` or at a
 *  close before the end. It listens from construction, so the source can supply data before the first read. Only one
 *  read waits at a time. `letGo` ends a pending read without destroying the stream. */
class ReadableChunks implements ChunkSource {
  private readonly stream: Readable
  private waiting: {
    resolve: (result: IteratorResult<Uint8Array<ArrayBuffer>>) => void
    reject: (error: unknown) => void
  } | null = null
  /** How the stream ended: at its end, or failing (a failure after its end wins); null while it goes on. */
  private over: { failed: false } | { failed: true; error: unknown } | null = null

  constructor(stream: Readable) {
    this.stream = stream
    if (stream.errored) this.over = { failed: true, error: stream.errored }
    else if (stream.readableEnded) this.over = ENDED
    else if (stream.destroyed) this.over = { failed: true, error: prematureClose() }
    stream.on('readable', this.wake)
    stream.on('end', this.end)
    stream.on('error', this.fail)
    stream.once('close', this.close)
  }

  next(): Promise<IteratorResult<Uint8Array<ArrayBuffer>>> {
    assert(this.waiting === null)
    const value: Uint8Array<ArrayBuffer> | null = this.stream.destroyed ? null : this.stream.read()
    if (value !== null) return Promise.resolve({ value, done: false })
    if (this.over?.failed) return Promise.reject(this.over.error)
    if (this.over) return Promise.resolve(DONE)
    return new Promise((resolve, reject) => (this.waiting = { resolve, reject }))
  }

  /** Ends the read under way as at the stream's end, and takes off the listeners that read the stream, so that its
   *  owner reads it as before (`'readable'` holds it out of flowing mode). Its error listener stays, reading nothing: an
   *  error the stream emits later reaches it, not the process. */
  letGo(): void {
    this.stream.off('end', this.end)
    this.stream.off('readable', this.wake)
    this.settle(DONE)
  }

  private readonly wake = (): void => {
    if (this.waiting === null) return
    const value: Uint8Array<ArrayBuffer> | null = this.stream.read()
    if (value !== null) this.settle({ value, done: false })
  }

  private readonly end = (): void => {
    this.over ??= ENDED
    this.settle(DONE)
  }

  private readonly fail = (error: unknown): void => {
    if (!this.over?.failed) this.over = { failed: true, error }
    const waiting = this.waiting
    this.waiting = null
    waiting?.reject(this.over.error)
  }

  private readonly close = (): void => {
    this.stream.off('error', this.fail)
    if (this.over === null) this.fail(prematureClose())
  }

  private settle(result: IteratorResult<Uint8Array<ArrayBuffer>>): void {
    const waiting = this.waiting
    this.waiting = null
    waiting?.resolve(result)
  }
}

/** A stream closed before its end, as Node's own iterator reports it (`ERR_STREAM_PREMATURE_CLOSE`). */
function prematureClose(): Error {
  return Object.assign(new Error('Premature close'), { code: 'ERR_STREAM_PREMATURE_CLOSE' })
}
