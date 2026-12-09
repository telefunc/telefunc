export { createPushSink }
export type { PushSink }

import type { Readable } from 'node:stream'
import { getStreamNodeModule } from './loadStreamNodeModule.js'
import { StreamAbortedError } from './StreamAbortedError.js'
import { createPushReadableStream, type PushReadableStream } from './pushReadableStream.js'

/** A server's body fed by `push`: a Node `Readable` where its host takes one, else a Web `ReadableStream`. */
type PushSink = PushReadable | PushReadableStream

function createPushSink(useNodeStream: boolean, onCancel: () => void, onPull: () => void): PushSink {
  return useNodeStream
    ? createPushReadable(onCancel, onPull)
    : createPushReadableStream<Uint8Array<ArrayBuffer>>(onCancel, onPull)
}

/** A Node `Readable` fed by `push`: `readable` is the body handed on, the rest stays with the producer. */
type PushReadable = {
  readonly readable: Readable
  push(chunk: Uint8Array): boolean
  close(): void
  /** Ends it at once, with what the consumer hasn't read: the body handed on fails with `StreamAbortedError`. */
  abort(): void
  /** Bytes pushed that the consumer hasn't read yet. */
  readonly bufferedAmount: number
}

function createPushReadable(onCancel: () => void, onDrain: () => void): PushReadable {
  const { Readable } = getStreamNodeModule()
  let ended = false
  let cancelled = false
  const readable = new Readable({
    read() {
      onDrain()
    },
    destroy(err, callback) {
      if (!ended && !cancelled) {
        cancelled = true
        onCancel()
      }
      callback(err)
    },
  })
  return {
    readable,
    push: (chunk) => readable.push(chunk),
    close: () => {
      if (ended || cancelled) return
      ended = true
      readable.push(null)
    },
    abort: () => {
      ended = true
      // The body's consumer takes the failure; none may be listening.
      readable.on('error', () => {})
      readable.destroy(new StreamAbortedError())
    },
    get bufferedAmount() {
      return readable.readableLength
    },
  }
}
