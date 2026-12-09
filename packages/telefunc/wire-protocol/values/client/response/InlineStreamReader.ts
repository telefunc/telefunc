export { InlineStreamReader }

import { decodeIndexedFrame, decodeU32, splitOwned } from '../../../wire/envelope.js'
import { STREAMING_ERROR_FRAME_MARKER } from '../../../constants.js'
import { throwAbortError } from '../../../../client/remoteTelefunctionCall/errors.js'
import { throwStreamError } from '../../streamError.js'
import { SseEvents } from '../../../wire/SseEvents.js'
import type { CallAbort } from '../../../../client/remoteTelefunctionCall/CallAbort.js'

const EMPTY = new Uint8Array(0)
/** What a read returns once the reader was let go. */
const CANCELLED = Symbol.for('telefunc.inlineStreamCancelled')
type OrCancelled<T> = T | typeof CANCELLED

type CallContext = {
  telefunctionName: string
  telefuncFilePath?: string
  abort: CallAbort
}

/** Reads length-prefixed inline response frames on demand, decoding SSE events where the response uses SSE. */
class InlineStreamReader {
  private released = false
  private buffer: Uint8Array<ArrayBuffer> = EMPTY
  private readonly sse: SseEvents | null

  constructor(
    private readonly reader: ReadableStreamDefaultReader<Uint8Array<ArrayBuffer>>,
    private readonly callContext: CallContext,
    isSse: boolean,
  ) {
    this.sse = isSse ? new SseEvents() : null
    // Cancel the reader on fetch abort so Chromium doesn't reject an unobserved body read.
    callContext.abort.signal.addEventListener('abort', this.onAbort, { once: true })
  }

  private readonly onAbort = () => this.cancel()

  cancel(): void {
    if (this.released) return
    // An errored body rejects its cancel; that error already reached the reads.
    this.reader.cancel().catch(() => {})
    this.release()
  }

  release(): void {
    if (this.released) return
    this.released = true
    this.buffer = EMPTY
    this.callContext.abort.signal.removeEventListener('abort', this.onAbort)
    this.reader.releaseLock()
  }

  /** The response's metadata, which comes first: only the call's abort cancels the reader before it. */
  async readMetadata(): Promise<Uint8Array<ArrayBuffer>> {
    const metadata = await this.readSized()
    if (metadata === CANCELLED) {
      throwAbortError(this.callContext.telefunctionName, this.callContext.telefuncFilePath, undefined)
    }
    return metadata
  }

  /** Read the next indexed frame from the wire.
   *  Returns { tag, index, payload } or null on terminator. Throws on error frames. */
  async readNextFrame(): Promise<{ tag: number; index: number; payload: Uint8Array<ArrayBuffer> } | null> {
    const len = await this.readU32()
    if (len === CANCELLED || len === 0) return null
    if (len === STREAMING_ERROR_FRAME_MARKER) {
      // Error frame: [ERROR_MARKER][u32 payload_len][payload_bytes]
      const errorBytes = await this.readSized()
      if (errorBytes === CANCELLED) return null
      throwStreamError(errorBytes, this.callContext)
    }
    const frameData = await this.readExact(len)
    return frameData === CANCELLED ? null : decodeIndexedFrame(frameData)
  }

  /** The bytes of a `[u32 length][bytes]`. */
  private async readSized(): Promise<OrCancelled<Uint8Array<ArrayBuffer>>> {
    const len = await this.readU32()
    return len === CANCELLED ? CANCELLED : this.readExact(len)
  }

  private async readU32(): Promise<OrCancelled<number>> {
    const buf = await this.readExact(4) // sizeof uint32
    return buf === CANCELLED ? CANCELLED : decodeU32(buf)
  }

  private async readExact(n: number): Promise<OrCancelled<Uint8Array<ArrayBuffer>>> {
    let parts: Uint8Array<ArrayBuffer>[] | undefined
    let length = this.buffer.length
    while (length < n) {
      const value = await this.readNextChunk()
      if (value === CANCELLED) return CANCELLED
      const gathered = (parts ??= this.buffer.length > 0 ? [this.buffer] : [])
      if (this.sse === null) {
        gathered.push(value)
        length += value.length
      } else {
        this.sse.push(value, (event) => {
          gathered.push(event)
          length += event.length
        })
      }
    }
    if (this.released) return CANCELLED
    if (parts) {
      const [result, rest] = splitOwned(parts, n)
      this.buffer = rest
      return result
    }
    const result = this.buffer.subarray(0, n)
    this.buffer = n < this.buffer.length ? this.buffer.subarray(n) : EMPTY
    return result
  }

  /** The body's next chunk. Throws when the body fails or ends before the frame. */
  private async readNextChunk(): Promise<OrCancelled<Uint8Array<ArrayBuffer>>> {
    // A body may fail with any value, `null` and `undefined` included.
    let failed = false
    let readError: unknown
    try {
      const { done, value } = await this.reader.read()
      if (!done) return value
    } catch (err) {
      failed = true
      readError = err
    }
    if (this.callContext.abort.signal.aborted) {
      throwAbortError(this.callContext.telefunctionName, this.callContext.telefuncFilePath, undefined)
    }
    if (this.released) return CANCELLED
    if (failed) throw readError
    throw new Error(
      this.sse === null
        ? 'Connection lost — the server closed the stream before all data was received.'
        : 'Connection lost — server closed the SSE stream before all data was received.',
    )
  }
}
