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

/** Shared Blob implementation — subclasses only provide `stream()`. */
abstract class BaseStreamBlob implements Blob {
  readonly [LAZY_BLOB_BRAND] = true
  abstract readonly size: number
  abstract readonly type: string
  abstract stream(): ReadableStream<Uint8Array<ArrayBuffer>>

  async arrayBuffer(): Promise<ArrayBuffer> {
    return (await this.bytes()).buffer
  }

  async bytes(): Promise<Uint8Array<ArrayBuffer>> {
    const reader = this.stream().getReader()
    const chunks: Uint8Array<ArrayBuffer>[] = []
    while (true) {
      const { done, value } = await reader.read()
      if (done) break
      chunks.push(value)
    }
    return concatAll(chunks)
  }

  async text(): Promise<string> {
    return textDecoder.decode(await this.bytes())
  }

  slice(start = 0, end = this.size, contentType?: string): Blob {
    const relStart = sliceIndex(start, this.size)
    const relEnd = sliceIndex(end, this.size)
    const sliceSize = Math.max(relEnd - relStart, 0)
    return new SlicedBlob(this, relStart, sliceSize, contentType ?? '')
  }

  get [Symbol.toStringTag](): string {
    return 'Blob'
  }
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

/**
 * A Blob backed by a stream callback that resolves a `ReadableStream` on first access.
 *
 * `size` and `type` are available immediately. Body data is pulled from the stream on
 * demand — no background pump. Each instance is **one-shot**: once consumed, further
 * reads throw. Subclasses that consume via a different path (e.g. StreamSource.bytes)
 * must call `markConsumed()` to enforce the guard.
 */
class LazyBlob extends BaseStreamBlob {
  readonly size: number
  readonly type: string

  private getStream: GetStream
  private consumed = false

  // Brand-checked `instanceof` — accepts any object carrying
  // the brand symbol, including plain objects across realms / serialization.
  static [Symbol.hasInstance](value: unknown): boolean {
    return isLazyBlob(value)
  }

  constructor(size: number, type: string, getStream: GetStream) {
    super()
    this.size = size
    this.type = type
    this.getStream = getStream
  }

  /** Subclasses overriding `bytes`/etc. that consume the source via a different path
   *  must call this to keep the one-shot guard honest. */
  protected markConsumed(): void {
    assertUsage(!this.consumed, 'Stream has already been consumed — each streaming Blob/File can only be read once.')
    this.consumed = true
  }

  /** Gives back a consumption that read nothing, so the blob can be read again. */
  protected markUnconsumed(): void {
    this.consumed = false
  }

  stream(): ReadableStream<Uint8Array<ArrayBuffer>> {
    this.markConsumed()
    return this.getStream()
  }
}

/** A byte-range view over a parent stream blob. Consuming the slice consumes the parent. */
class SlicedBlob extends BaseStreamBlob {
  readonly size: number
  readonly type: string

  private parent: BaseStreamBlob
  private start: number

  constructor(parent: BaseStreamBlob, start: number, size: number, type: string) {
    super()
    this.parent = parent
    this.start = start
    this.size = size
    this.type = type
  }

  stream(): ReadableStream<Uint8Array<ArrayBuffer>> {
    // An empty slice reads none of its parent, which stays readable.
    if (this.size === 0) return new ReadableStream({ start: (controller) => controller.close() })
    let parentReader: ReadableStreamDefaultReader<Uint8Array<ArrayBuffer>>
    let pos = 0
    const start = this.start
    const end = start + this.size
    return new ReadableStream<Uint8Array<ArrayBuffer>>({
      start: () => {
        parentReader = this.parent.stream().getReader()
      },
      // A chunk wholly before the slice enqueues nothing, so the pull reads on till one that does, or the end.
      pull: async (controller) => {
        while (true) {
          const { done, value } = await parentReader.read()
          if (done) return controller.close()
          const from = Math.max(start - pos, 0)
          const to = Math.min(end - pos, value.byteLength)
          pos += value.byteLength
          if (to > from) controller.enqueue(value.subarray(from, to))
          if (pos >= end) {
            controller.close()
            return parentReader.cancel()
          }
          if (to > from) return
        }
      },
      cancel: async () => {
        await parentReader?.cancel()
      },
    })
  }
}

/**
 * A File implementation backed by a stream callback. Extends LazyBlob with `name`,
 * `lastModified`, and `webkitRelativePath`.
 */
class LazyFile extends LazyBlob {
  readonly name: string
  readonly lastModified: number
  readonly webkitRelativePath: string = ''
  readonly [LAZY_FILE_BRAND] = true

  static override [Symbol.hasInstance](value: unknown): boolean {
    return isLazyFile(value)
  }

  constructor(size: number, type: string, name: string, lastModified: number, getStream: GetStream) {
    super(size, type, getStream)
    this.name = name
    this.lastModified = lastModified
  }

  override get [Symbol.toStringTag](): string {
    return 'File'
  }
}
