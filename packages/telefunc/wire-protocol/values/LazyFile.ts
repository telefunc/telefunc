export { LazyBlob }
export { LazyFile }
export { isLazyBlob }
export { isLazyFile }
export { isBlob }
export { isFile }

import { isObject } from '../../utils/isObject.js'
import { assertUsage } from '../../utils/assert.js'
import { textDecoder, concatAll } from '../wire/envelope.js'

const LAZY_BLOB_BRAND = Symbol.for('telefunc.LazyBlob')
const LAZY_FILE_BRAND = Symbol.for('telefunc.LazyFile')

function isLazyBlob(value: unknown): value is Blob {
  return isObject(value) && value[LAZY_BLOB_BRAND] === true
}

function isLazyFile(value: unknown): value is LazyFile {
  return isObject(value) && value[LAZY_FILE_BRAND] === true
}

/** Whether `value` is a `Blob`, such as one a telefunction receives from the client, see https://telefunc.com/shield */
function isBlob(value: unknown): value is Blob {
  return value instanceof Blob || isLazyBlob(value)
}

/** Whether `value` is a `File`, such as one a telefunction receives from the client, see https://telefunc.com/shield */
function isFile(value: unknown): value is File {
  return value instanceof File || isLazyFile(value)
}

// Caller builds the ReadableStream — including its `cancel` hook for upstream
// cancellation. We return it as-is from `stream()`.
type GetStream = () => ReadableStream<Uint8Array<ArrayBuffer>>

class StreamBody {
  private consumed = false

  constructor(private readonly getStream: GetStream) {}

  markConsumed(): void {
    assertUsage(!this.consumed, 'Stream has already been consumed — each streaming Blob/File can only be read once.')
    this.consumed = true
  }

  markUnconsumed(): void {
    this.consumed = false
  }

  stream(): ReadableStream<Uint8Array<ArrayBuffer>> {
    this.markConsumed()
    return this.getStream()
  }
}

async function arrayBuffer(this: Blob): Promise<ArrayBuffer> {
  return (await this.bytes()).buffer
}

async function bytes(this: Blob): Promise<Uint8Array<ArrayBuffer>> {
  const reader = this.stream().getReader()
  const chunks: Uint8Array<ArrayBuffer>[] = []
  try {
    while (true) {
      const { done, value } = await reader.read()
      if (done) break
      chunks.push(value)
    }
  } finally {
    reader.releaseLock()
  }
  return concatAll(chunks)
}

async function text(this: Blob): Promise<string> {
  return textDecoder.decode(await this.bytes())
}

function slice(this: Blob, start = 0, end = this.size, contentType?: string): Blob {
  const relStart = sliceIndex(start, this.size)
  const relEnd = sliceIndex(end, this.size)
  const sliceSize = Math.max(relEnd - relStart, 0)
  return new SlicedBlob(this, relStart, sliceSize, contentType ?? '')
}

/** Where `index` falls in a blob of `size`, as `Blob.slice` takes it: converted as WebIDL's `[Clamp] long long` (NaN is
 *  0, a half rounds to the even integer), then counted from the end where below 0. */
function sliceIndex(index: number, size: number): number {
  let whole = Math.round(index)
  if (Number.isNaN(whole)) return 0
  // `Math.round` takes a half up: where that lands on an odd integer, the even one is below it.
  if (whole - index === 0.5 && whole % 2 !== 0) whole--
  return whole < 0 ? Math.max(size + whole, 0) : Math.min(whole, size)
}

/** A Blob backed by a stream that can be read once. */
class LazyBlob extends Blob {
  readonly [LAZY_BLOB_BRAND] = true
  private readonly body: StreamBody

  static [Symbol.hasInstance](value: unknown): boolean {
    return isLazyBlob(value)
  }

  constructor(
    private readonly blobSize: number,
    private readonly blobType: string,
    getStream: GetStream,
  ) {
    super([], { type: blobType })
    this.body = new StreamBody(getStream)
  }

  override get size(): number {
    return this.blobSize
  }

  override get type(): string {
    return this.blobType
  }

  override arrayBuffer = arrayBuffer
  override bytes = bytes
  override text = text
  override slice = slice

  override stream(): ReadableStream<Uint8Array<ArrayBuffer>> {
    return this.body.stream()
  }

  protected markConsumed(): void {
    this.body.markConsumed()
  }

  protected markUnconsumed(): void {
    this.body.markUnconsumed()
  }
}

/** A File backed by a stream that can be read once. */
class LazyFile extends File {
  readonly [LAZY_BLOB_BRAND] = true
  readonly [LAZY_FILE_BRAND] = true
  private readonly body: StreamBody

  static [Symbol.hasInstance](value: unknown): boolean {
    return isLazyFile(value)
  }

  constructor(
    private readonly fileSize: number,
    private readonly fileType: string,
    private readonly fileName: string,
    private readonly fileLastModified: number,
    getStream: GetStream,
  ) {
    super([], fileName, { type: fileType, lastModified: fileLastModified })
    this.body = new StreamBody(getStream)
  }

  override get size(): number {
    return this.fileSize
  }

  override get type(): string {
    return this.fileType
  }

  override get name(): string {
    return this.fileName
  }

  override get lastModified(): number {
    return this.fileLastModified
  }

  override get webkitRelativePath(): string {
    return ''
  }

  override arrayBuffer = arrayBuffer
  override bytes = bytes
  override text = text
  override slice = slice

  override stream(): ReadableStream<Uint8Array<ArrayBuffer>> {
    return this.body.stream()
  }

  protected markConsumed(): void {
    this.body.markConsumed()
  }

  protected markUnconsumed(): void {
    this.body.markUnconsumed()
  }
}

/** A byte-range view over a parent stream blob. Consuming the slice consumes the parent. */
class SlicedBlob extends Blob {
  readonly [LAZY_BLOB_BRAND] = true

  constructor(
    private readonly parent: Blob,
    private readonly start: number,
    private readonly blobSize: number,
    private readonly blobType: string,
  ) {
    super([], { type: blobType })
  }

  override get size(): number {
    return this.blobSize
  }

  override get type(): string {
    return this.blobType
  }

  override arrayBuffer = arrayBuffer
  override bytes = bytes
  override text = text
  override slice = slice

  override stream(): ReadableStream<Uint8Array<ArrayBuffer>> {
    // An empty slice reads none of its parent, which stays readable.
    if (this.size === 0) return new ReadableStream({ start: (controller) => controller.close() })
    let parentReader: ReadableStreamDefaultReader<Uint8Array<ArrayBuffer>>
    let pos = 0
    const start = this.start
    const end = start + this.size
    async function cancel(reason?: unknown): Promise<void> {
      try {
        await parentReader.cancel(reason)
      } finally {
        parentReader.releaseLock()
      }
    }
    return new ReadableStream<Uint8Array<ArrayBuffer>>({
      start: () => {
        parentReader = this.parent.stream().getReader()
      },
      // A chunk wholly before the slice enqueues nothing, so the pull reads on till one that does, or the end.
      pull: async (controller) => {
        try {
          while (true) {
            const { done, value } = await parentReader.read()
            if (done) {
              parentReader.releaseLock()
              return controller.close()
            }
            const from = Math.max(start - pos, 0)
            const to = Math.min(end - pos, value.byteLength)
            pos += value.byteLength
            if (to > from) controller.enqueue(value.subarray(from, to))
            if (pos >= end) {
              controller.close()
              return cancel()
            }
            if (to > from) return
          }
        } catch (error) {
          parentReader.releaseLock()
          throw error
        }
      },
      cancel,
    })
  }
}
