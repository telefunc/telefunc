export { InlineStreamReader }

import { decodeIndexedFrame, decodeU32, splitOwned } from '../../../wire/envelope.js'
import { STREAMING_ERROR_FRAME_MARKER } from '../../../constants.js'
import { throwAbortError } from '../../../../client/remoteTelefunctionCall/errors.js'
import { throwStreamError } from '../../streamError.js'
import { SseEvents } from '../../../wire/SseEvents.js'
import { assert } from '../../../../utils/assert.js'
import type { CallAbort } from '../../../../client/remoteTelefunctionCall/CallAbort.js'

const EMPTY = new Uint8Array(0)
/** What a read returns once the reader was cancelled. */
const CANCELLED = Symbol.for('telefunc.inlineStreamCancelled')
type OrCancelled<T> = T | typeof CANCELLED

type CallContext = {
  telefunctionName: string
  telefuncFilePath?: string
  abort: CallAbort
}

/** Reads length-prefixed inline response frames on demand, decoding SSE events where the response uses SSE. */
class InlineStreamReader {
  private cancelled = false
  private cancellation?: Promise<void>
  private finished = false
  private buffer: Uint8Array<ArrayBuffer> = EMPTY
  private readonly sse: SseEvents | null
  /** The body keeps the caller's signal linked while it's read. */
  private readonly release: () => void
  private readonly forgetAbort: () => void

  constructor(
    private readonly reader: ReadableStreamDefaultReader<Uint8Array<ArrayBuffer>>,
    private readonly callContext: CallContext,
    { sse }: { sse: boolean },
  ) {
    this.sse = sse ? new SseEvents() : null
    this.release = callContext.abort.hold()
    this.forgetAbort = callContext.abort.onAbort(() => {
      void this.cancel()
    })
  }

  cancel(): Promise<void> {
    if (this.cancellation) return this.cancellation
    if (this.finished) return Promise.resolve()
    this.cancelled = true
    return (this.cancellation = this.cancelReader())
  }

  private async cancelReader(): Promise<void> {
    try {
      await this.reader.cancel()
    } catch {
      // The errored body already rejected its read.
    } finally {
      this.finish()
    }
  }

  /** Releases the reader and the caller's signal: the body was read to its end, or no value reads it anymore. */
  finish(): void {
    if (this.finished) return
    this.finished = true
    this.buffer = EMPTY
    this.forgetAbort()
    this.reader.releaseLock()
    this.release()
  }

  /** The response's metadata, which comes first, before anything may cancel the reader. */
  async readMetadata(): Promise<Uint8Array<ArrayBuffer>> {
    const metadata = await this.readSized()
    assert(metadata !== CANCELLED)
    return metadata
  }

  /** Read the next indexed frame from the wire.
   *  Returns { tag, index, payload } or null on terminator. Throws on error frames. */
  async readNextFrame(): Promise<{ tag: number; index: number; payload: Uint8Array<ArrayBuffer> } | null> {
    const len = await this.readU32()
    if (len === CANCELLED) return null
    if (len === 0) {
      this.finish()
      return null
    }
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
    if (this.cancelled) return CANCELLED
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
    let readError: unknown
    try {
      const { done, value } = await this.reader.read()
      if (!done) return value
    } catch (err) {
      readError = err
    }
    if (this.callContext.abort.signal.aborted) {
      throwAbortError(this.callContext.telefunctionName, this.callContext.telefuncFilePath, undefined)
    }
    if (this.cancelled) return CANCELLED
    throw (
      readError ??
      new Error(
        this.sse === null
          ? 'Connection lost — the server closed the stream before all data was received.'
          : 'Connection lost — server closed the SSE stream before all data was received.',
      )
    )
  }
}
