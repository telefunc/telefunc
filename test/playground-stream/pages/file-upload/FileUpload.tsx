export { FileUpload }

import React, { useEffect, useState } from 'react'
import {
  onUploadFile,
  onUploadMultiple,
  onUploadArray,
  onUploadStream,
  onUploadArrayBuffer,
  onReadTwice,
  onUploadOutOfOrder,
  onUploadCancelSecond,
  onUploadAfterFailedStart,
  onUploadBackpressure,
  onUploadSlice,
  onUploadEmpty,
  onUploadManyFiles,
  onUploadBinary,
  onUploadMixed,
  onUploadLarge,
  onUploadSliceMiddle,
  onUploadSliceNegative,
  onUploadSliceEmpty,
  onUploadConcurrent,
  onUploadProps,
  onUploadIgnored,
  onReturnChannelIgnoringFile,
  onGreet,
  onTransferFirstFile,
} from './FileUpload.telefunc'

/** The channel `#test-channel-unread-file` got: held, so that it isn't collected while the row reads it. */
let heldChannel: Awaited<ReturnType<typeof onReturnChannelIgnoringFile>> | undefined

async function errorOf(call: Promise<unknown>): Promise<string | null> {
  try {
    await call
    return null
  } catch (err) {
    return String(err)
  }
}

function FileUpload() {
  const [result, setResult] = useState<string>('')
  const [hydrated, setHydrated] = useState(false)
  useEffect(() => setHydrated(true), [])

  const file = (name: string, content: string) => new File([content], name, { type: 'text/plain' })

  async function tooLargeThenSmall(call: (text: string) => Promise<unknown>) {
    const error = await errorOf(call('x'.repeat(5 * 1024 * 1024)))
    setResult(JSON.stringify({ error, next: await onGreet() }))
  }

  return (
    <div>
      <h2>File Upload Tests</h2>
      {hydrated && <span id="hydrated" />}

      <button
        id="test-single"
        onClick={async () => {
          const res = await onUploadFile(file('test.txt', 'hello'), 'desc1')
          setResult(JSON.stringify(res))
        }}
      >
        Single file
      </button>

      {[false, true].map((parallel) => (
        <button
          id={parallel ? 'test-multiple' : 'test-multiple-only'}
          key={String(parallel)}
          onClick={async () => {
            const res = await onUploadMultiple(file('a.txt', 'aaa'), file('b.txt', 'bbb'), parallel)
            setResult(JSON.stringify(res))
          }}
        >
          {parallel ? 'Read multiple files in parallel' : 'Read multiple files'}
        </button>
      ))}

      <button
        id="test-array"
        onClick={async () => {
          const res = await onUploadArray([file('x.txt', 'xxx'), file('y.txt', 'yyy'), file('z.txt', 'zzz')])
          setResult(JSON.stringify(res))
        }}
      >
        File[] array
      </button>

      <button
        id="test-stream"
        onClick={async () => {
          const res = await onUploadStream(file('s.txt', 'streamed'.repeat(100_000)))
          setResult(JSON.stringify(res))
        }}
      >
        file.stream()
      </button>

      <button
        id="test-arraybuffer"
        onClick={async () => {
          const res = await onUploadArrayBuffer(file('ab.txt', 'buffered'))
          setResult(JSON.stringify(res))
        }}
      >
        file.arrayBuffer()
      </button>

      <button
        id="test-read-twice"
        onClick={async () => {
          const res = await onReadTwice(file('twice.txt', 'data'))
          setResult(JSON.stringify(res))
        }}
      >
        Read twice
      </button>

      <button
        id="test-backpressure"
        onClick={async () => {
          setResult('')
          // Build a 100 MB File using a single 1 MB buffer repeated 100 times.
          // The Blob constructor references the chunks without copying them, so
          // the client allocates only ~1 MB regardless of the total file size.
          const CHUNK_SIZE = 1024 * 1024 // 1 MB
          const CHUNKS = 100 // 100 MB total
          const chunk = new Uint8Array(CHUNK_SIZE).fill(97)
          const largeFile = new File(
            Array.from({ length: CHUNKS }, () => chunk),
            'large.bin',
            {
              type: 'application/octet-stream',
            },
          )
          const res = await onUploadBackpressure(largeFile)
          setResult(JSON.stringify({ ...res, done: true }))
        }}
      >
        Backpressure
      </button>

      <button
        id="test-slice"
        onClick={async () => {
          const res = await onUploadSlice(file('slice.txt', 'hello world'))
          setResult(JSON.stringify(res))
        }}
      >
        file.slice()
      </button>

      <button
        id="test-out-of-order"
        onClick={async () => {
          const res = await onUploadOutOfOrder(file('first.txt', 'AAA'), file('second.txt', 'BBB'))
          setResult(JSON.stringify(res))
        }}
      >
        Out of order
      </button>

      {[false, true].map((readFirst) => (
        <button
          id={readFirst ? 'test-cancel-second' : 'test-cancel-second-only'}
          key={String(readFirst)}
          onClick={async () => {
            // The first file large enough that its bytes still arrive as the server cancels the second
            const res = await onUploadCancelSecond(
              file('first.txt', 'A'.repeat(16 * 1024 * 1024)),
              file('second.txt', 'BBB'),
              file('third.txt', 'CCC'),
              readFirst,
            )
            setResult(JSON.stringify(res))
          }}
        >
          {readFirst ? 'Cancel the second and part of the first' : 'Cancel the second file'}
        </button>
      ))}

      <button
        id="test-after-failed-start"
        onClick={async () => {
          const res = await onUploadAfterFailedStart(
            file('first.txt', 'AAA'),
            file('second.txt', 'BBB'),
            file('third.txt', 'CCC'),
          )
          setResult(JSON.stringify(res))
        }}
      >
        After a failed start
      </button>

      <button
        id="test-empty"
        onClick={async () => {
          const res = await onUploadEmpty(new File([], 'empty.txt', { type: 'text/plain' }))
          setResult(JSON.stringify(res))
        }}
      >
        Empty file
      </button>

      <button
        id="test-many-files"
        onClick={async () => {
          const files = Array.from({ length: 20 }, (_, i) => file(`file${i}.txt`, `content${i}`))
          const res = await onUploadManyFiles(files)
          setResult(JSON.stringify(res))
        }}
      >
        20 files
      </button>

      <button
        id="test-binary"
        onClick={async () => {
          // Create binary content: bytes 0-255 repeated
          const bytes = new Uint8Array(1024)
          for (let i = 0; i < bytes.length; i++) bytes[i] = i % 256
          const res = await onUploadBinary(new File([bytes], 'binary.bin', { type: 'application/octet-stream' }))
          setResult(JSON.stringify(res))
        }}
      >
        Binary
      </button>

      <button
        id="test-mixed"
        onClick={async () => {
          const res = await onUploadMixed(
            file('m1.txt', 'hello'),
            'my-label',
            42,
            { deep: { file: file('m2.txt', 'world'), tags: ['a', 'b'] } },
            true,
          )
          setResult(JSON.stringify(res))
        }}
      >
        Mixed args
      </button>

      <button
        id="test-large"
        onClick={async () => {
          // 50MB file
          const content = 'X'.repeat(50 * 1024 * 1024)
          const res = await onUploadLarge(new File([content], 'large.bin', { type: 'application/octet-stream' }))
          setResult(JSON.stringify(res))
        }}
      >
        50MB file
      </button>

      <button
        id="test-slice-middle"
        onClick={async () => {
          const res = await onUploadSliceMiddle(file('mid.txt', 'abcdefghij'))
          setResult(JSON.stringify(res))
        }}
      >
        Slice middle
      </button>

      <button
        id="test-slice-negative"
        onClick={async () => {
          const res = await onUploadSliceNegative(file('neg.txt', 'abcdefghij'))
          setResult(JSON.stringify(res))
        }}
      >
        Slice negative
      </button>

      <button
        id="test-slice-empty"
        onClick={async () => {
          const res = await onUploadSliceEmpty(file('se.txt', 'abcdefghij'))
          setResult(JSON.stringify(res))
        }}
      >
        Slice empty
      </button>

      <button
        id="test-concurrent"
        onClick={async () => {
          // Fire 5 concurrent uploads
          const results = await Promise.all(
            Array.from({ length: 5 }, (_, i) => onUploadConcurrent(file(`c${i}.txt`, `data${i}`), i)),
          )
          setResult(JSON.stringify(results))
        }}
      >
        Concurrent
      </button>

      <button
        id="test-props"
        onClick={async () => {
          const f = new File(['hello'], 'props.txt', { type: 'text/plain', lastModified: 1700000000000 })
          const res = await onUploadProps(f)
          setResult(JSON.stringify(res))
        }}
      >
        Props round-trip
      </button>

      <button
        id="test-ignored"
        onClick={async () => {
          const res = await onUploadIgnored(file('ig1.txt', 'ignored1'), file('ig2.txt', 'ignored2'))
          setResult(JSON.stringify(res))
        }}
      >
        Ignored files
      </button>

      <button
        id="test-channel-unread-file"
        onClick={async () => {
          const upload = new File([new Uint8Array(32 * 1024)], 'unread.bin', { type: 'application/octet-stream' })
          try {
            heldChannel = await onReturnChannelIgnoringFile(upload)
            heldChannel.listen((message) => setResult(JSON.stringify({ received: message })))
          } catch (err) {
            setResult(JSON.stringify({ failed: String(err) }))
          }
        }}
      >
        Channel returned, its File unread
      </button>

      <button
        id="test-transfer-first-file"
        onClick={async () => {
          const size = 1024 * 1024
          const first = new File([new Uint8Array(size).fill(1)], 'first.bin')
          const second = new File([new Uint8Array(size).fill(2)], 'second.bin')
          setResult(JSON.stringify(await onTransferFirstFile(first, second)))
        }}
      >
        First file's chunks transferred
      </button>

      <button id="test-too-large" onClick={() => tooLargeThenSmall((text) => onGreet(text))}>
        Too large, then small
      </button>
      <button
        id="test-too-large-file"
        onClick={() => tooLargeThenSmall((text) => onUploadFile(file('large.txt', text), text))}
      >
        Too large beside a file, then small
      </button>

      <pre id="upload-result">{result}</pre>
    </div>
  )
}
