export { UploadBodyReader }

import type { Readable } from 'node:stream'
import { assert, assertUsage, assertWarning } from '../../../../utils/assert.js'
import { createDeferred, type Deferred } from '../../../../utils/createDeferred.js'
import { FrameReader, type StreamTruncatedError } from '../../../wire/FrameReader.js'
import { ProtocolViolationError } from '../../../wire/protocolViolation.js'

/** Reads a framed metadata envelope followed by files in their declared order. */
class UploadBodyReader {
  private readonly frames: FrameReader
  /** Aborts once the client is gone. */
  private readonly clientGone: AbortSignal
  private readonly unwatchClient: () => void
  private readonly fileSizes = new Map<number, number>()
  /** Files with a stream, including cancelled files whose bytes a later pull still has to skip. */
  private readonly files = new Map<number, FileRead>()
  private filesClosed = false
  /** The position: the file the next byte of the body belongs to, and its bytes not yet read (unset until it is first
   *  read or passed). */
  private next = 0
  private left: number | undefined
  /** The file whose pull owns the body position, including while it skips earlier files. */
  private holder: FileRead | null = null
  /** Wakes waiting pulls when the position is released or an earlier file closes, cancels, or unlocks. */
  private positionChanged: Deferred<void> | null = null

  constructor(source: ReadableStream<Uint8Array<ArrayBuffer>> | Readable, clientGone: AbortSignal) {
    this.frames = new FrameReader(source)
    this.clientGone = clientGone
    const leftByClient = () => this.leftByClient(clientGone.reason)
    if (clientGone.aborted) leftByClient()
    else clientGone.addEventListener('abort', leftByClient, { once: true })
    this.unwatchClient = () => clientGone.removeEventListener('abort', leftByClient)
    this.frames.onEnd = this.unwatchClient
  }

  readFrame(maxBytes: number): Promise<Uint8Array<ArrayBuffer> | null> {
    return this.frames.readFrame(maxBytes)
  }

  truncation(): StreamTruncatedError {
    return this.frames.truncation()
  }

  letGo(): void {
    this.frames.letGo()
    this.failOpenFiles()
  }

  /** Reads off what's left once its request closes, so the host can reuse the connection. */
  async discardRest(): Promise<void> {
    try {
      const draining = this.frames.discardRest(this.clientGone.aborted ? 'client' : 'server')
      this.failOpenFiles()
      await draining
    } finally {
      this.unwatchClient()
    }
  }

  private leftByClient(reason: unknown): void {
    this.frames.leftByClient(reason)
    if (this.frames.truncation().by !== 'body') this.failOpenFiles()
  }

  /** Registers the size declared in the metadata. The file pulls bytes when it is read. */
  registerFile(index: number, size: number): () => ReadableStream<Uint8Array<ArrayBuffer>> {
    this.fileSizes.set(index, size)
    return () => this.fileStream(index)
  }

  /** A later pull waits for a locked earlier file. It discards earlier files without a reader. */
  private fileStream(index: number): ReadableStream<Uint8Array<ArrayBuffer>> {
    const file = new FileRead(index, this.pullFile, this.cancelFile, () => this.wake())
    if (this.filesClosed) file.fail(this.frames.truncation())
    else this.files.set(index, file)
    return file.stream
  }

  private readonly pullFile = async (file: FileRead): Promise<void> => {
    // A stream pulls only while open: closing, failing or cancelling it ends its pulls.
    assert(!file.over)
    if (this.holder === null && this.next === file.index) this.holder = file
    else {
      try {
        if (!(await this.takePosition(file))) return
      } catch (error) {
        file.fail(error)
        return
      }
    }
    try {
      const left = this.leftOfNext()
      if (left === 0) return this.fileDone(file)
      const bytes = this.frames.takeBuffered(left) ?? (await this.frames.pullBytes(left))
      if (bytes === null) throw this.frames.truncation()
      // A file can transfer its chunk's buffer, so it must own the whole buffer.
      const chunk = bytes.byteLength === bytes.buffer.byteLength ? bytes : new Uint8Array(bytes)
      this.left = left - chunk.length
      // Cancelled while the read was under way: the bytes it took are read, and dropped.
      if (!file.over) file.enqueue(chunk)
      if (this.left === 0) this.fileDone(file)
    } catch (error) {
      file.fail(error)
    } finally {
      this.release()
    }
  }

  private readonly cancelFile = (file: FileRead): void => {
    file.cancel()
    // An in-flight pull advances the position before waking later files.
    if (this.holder !== file) this.wake()
  }

  private async takePosition(file: FileRead): Promise<boolean> {
    while (!file.over) {
      assertUsage(
        file.index >= this.next,
        `File argument ${file.index} has already been consumed (currently at ${this.next}). File arguments must be read in order.`,
      )
      if (this.holder === null) {
        if (this.next === file.index) {
          this.holder = file
          return true
        }
        const earlier = this.files.get(this.next)
        if (earlier?.over || !earlier?.stream.locked) {
          this.holder = file
          try {
            assertWarning(
              earlier?.over === true,
              `File arguments are being consumed out of order (reading ${file.index}, expected ${this.next}). Skipped files will be unreadable. For correct behavior, consume file arguments in the order they appear.`,
              { onlyOnce: true },
            )
            await this.frames.skipBytes(this.leftOfNext())
            this.files.delete(this.next)
            this.next++
            this.left = undefined
          } finally {
            this.release()
          }
          continue
        }
      }
      this.positionChanged ??= createDeferred()
      await this.positionChanged.promise
    }
    return false
  }

  /** The bytes not yet read of the file at the position. A file the call's metadata doesn't declare is malformed. */
  private leftOfNext(): number {
    this.left ??= this.fileSizes.get(this.next)
    if (this.left === undefined) throw new ProtocolViolationError(`the call's metadata declares no file ${this.next}`)
    return this.left
  }

  private fileDone(file: FileRead): void {
    file.close()
    this.files.delete(file.index)
    this.next++
    this.left = undefined
  }

  private failOpenFiles(): void {
    if (this.filesClosed) return
    this.filesClosed = true
    const error = this.frames.truncation()
    for (const file of this.files.values()) file.fail(error)
    this.files.clear()
    this.wake()
  }

  /** Lets go of the position, and wakes the reads that wait for it. */
  private release(): void {
    this.holder = null
    this.wake()
  }

  /** Wakes the reads that wait for the position. */
  private wake(): void {
    const change = this.positionChanged
    this.positionChanged = null
    change?.resolve()
  }
}

class FileRead {
  readonly index: number
  readonly stream: ReadableStream<Uint8Array<ArrayBuffer>>
  private controller: ReadableStreamDefaultController<Uint8Array<ArrayBuffer>> | null = null

  constructor(
    index: number,
    pull: (file: FileRead) => Promise<void>,
    cancel: (file: FileRead) => void,
    onReaderReleased: () => void,
  ) {
    this.index = index
    this.stream = new ReadableStream<Uint8Array<ArrayBuffer>>(
      {
        start: (controller) => void (this.controller = controller),
        pull: () => pull(this),
        cancel: () => cancel(this),
      },
      { highWaterMark: 0 },
    )
    const stream = this.stream
    Object.defineProperty(stream, 'getReader', {
      configurable: true,
      writable: true,
      value(this: typeof stream, ...args: Parameters<typeof stream.getReader>) {
        const reader = ReadableStream.prototype.getReader.apply(this, args)
        if (this === stream) {
          void reader.closed.catch(() => {
            if (!stream.locked) onReaderReleased()
          })
        }
        return reader
      },
    })
  }

  get over(): boolean {
    return this.controller === null
  }

  enqueue(chunk: Uint8Array<ArrayBuffer>): void {
    assert(this.controller !== null)
    this.controller.enqueue(chunk)
  }

  cancel(): void {
    this.controller = null
  }

  close(): void {
    this.controller?.close()
    this.controller = null
  }

  fail(error: unknown): void {
    this.controller?.error(error)
    this.controller = null
  }
}
