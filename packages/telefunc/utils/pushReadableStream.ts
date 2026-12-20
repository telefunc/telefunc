export { createPushReadableStream }
export type { PushReadableStream }

import { StreamAbortedError } from './StreamAbortedError.js'

/**
 * A Web `ReadableStream` fed by `push`: `readable` is the body handed on, the rest stays with the producer.
 *
 * `push` answers whether the queue has room once the chunk is in it, which is only while a read was waiting and took
 * it, and `false` once closed: a producer pacing on it waits for `onPull` after a `false`. `onCancel` fires once when
 * the consumer cancels the stream; `close()` and `abort()` don't fire it.
 */

type PushReadableStream<T extends Uint8Array = Uint8Array<ArrayBuffer>> = {
  readonly readable: ReadableStream<T>
  push(chunk: T): boolean
  close(): void
  /** Ends it at once, with what the consumer hasn't read: the body handed on fails with `StreamAbortedError`. */
  abort(): void
  readonly isClosed: boolean
  /** Bytes pushed that the consumer hasn't read yet; once closed, those it hadn't read at `close()`, till `abort()` or a
   *  cancel. */
  readonly bufferedAmount: number
}

/** Counted in bytes so the queue reports them. A one-byte mark keeps `push`'s answer what a one-chunk mark gave: room
 *  only while nothing waits, since no chunk pushed is empty. */
const HIGH_WATER_MARK = 1

function createPushReadableStream<T extends Uint8Array = Uint8Array<ArrayBuffer>>(
  onCancel?: () => void,
  onPull?: () => void,
): PushReadableStream<T> {
  let controller!: ReadableStreamDefaultController<T>
  let closed = false
  let closedQueued = 0
  const queued = () => HIGH_WATER_MARK - (controller.desiredSize ?? HIGH_WATER_MARK)
  const readable = new ReadableStream<T>(
    {
      start: (c) => {
        controller = c
      },
      pull: () => {
        onPull?.()
      },
      cancel: () => {
        closed = true
        closedQueued = 0
        onCancel?.()
      },
    },
    { highWaterMark: HIGH_WATER_MARK, size: (chunk) => chunk.byteLength },
  )
  return {
    readable,
    push: (chunk) => {
      if (closed) return false
      controller.enqueue(chunk)
      return (controller.desiredSize ?? 1) > 0
    },
    close: () => {
      if (closed) return
      closed = true
      closedQueued = queued()
      controller.close()
    },
    abort: () => {
      closed = true
      closedQueued = 0
      controller.error(new StreamAbortedError())
    },
    get isClosed() {
      return closed
    },
    get bufferedAmount() {
      return closed ? closedQueued : queued()
    },
  }
}
