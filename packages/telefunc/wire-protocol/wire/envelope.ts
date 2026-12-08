export {
  U32_SIZE,
  encodeU32,
  decodeU32,
  concat,
  concatAll,
  splitOwned,
  encodeIndexedFrame,
  decodeIndexedFrame,
  ownIndexedPayload,
  encodeRequestEnvelope,
  encodeSseRequest,
  encodeSseRequestMetadata,
  encodeLengthPrefixedBlob,
  parseSseRequestMetadata,
  textEncoder,
  textDecoder,
  decodeTextChunks,
}
export type { SseRequestMetadata }

import { assert } from '../../utils/assert.js'
import { isObject } from '../../utils/isObject.js'
import { assertProtocol } from './protocolViolation.js'

const textEncoderInstance = new TextEncoder()
const textEncoder = {
  encode: (input?: string): Uint8Array<ArrayBuffer> => textEncoderInstance.encode(input) as Uint8Array<ArrayBuffer>,
}
const textDecoder = new TextDecoder()

async function decodeTextChunks(chunks: AsyncIterable<unknown>): Promise<string> {
  const decoder = new TextDecoder()
  let text = ''
  for await (const chunk of chunks) {
    // A string ends the preceding run of UTF-8 bytes.
    if (typeof chunk === 'string') text += decoder.decode() + chunk
    else if (chunk instanceof Uint8Array) text += decoder.decode(chunk, { stream: true })
    else throw new TypeError('Received non-Uint8Array chunk')
  }
  return text + decoder.decode()
}

const U32_SIZE = 4 // byte size of a uint32
const EMPTY = new Uint8Array(0)

type RequestEnvelopePart = Blob | Uint8Array<ArrayBuffer>

function encodeU32(n: number): Uint8Array<ArrayBuffer> {
  const buf = new Uint8Array(U32_SIZE)
  writeU32(buf, 0, n)
  return buf
}

/** Writes `n` as a big-endian u32 at `at`, as `DataView.setUint32` does, without a DataView per call. */
function writeU32(bytes: Uint8Array, at: number, n: number): void {
  bytes[at] = n >>> 24
  bytes[at + 1] = n >>> 16
  bytes[at + 2] = n >>> 8
  bytes[at + 3] = n
}

/** Reads the big-endian u32 at `offset`, as `writeU32` writes it. */
function decodeU32(bytes: Uint8Array, offset = 0): number {
  assert(offset + U32_SIZE <= bytes.length)
  return (
    (((bytes[offset] as number) << 24) |
      ((bytes[offset + 1] as number) << 16) |
      ((bytes[offset + 2] as number) << 8) |
      (bytes[offset + 3] as number)) >>>
    0
  )
}

function concat(...parts: Uint8Array<ArrayBuffer>[]): Uint8Array<ArrayBuffer> {
  if (parts.length === 2) {
    const [a, b] = parts as [Uint8Array<ArrayBuffer>, Uint8Array<ArrayBuffer>]
    const result = new Uint8Array(a.length + b.length)
    result.set(a, 0)
    result.set(b, a.length)
    return result
  }
  return concatAll(parts)
}

/** `concat` for a list a spread call can't pass: past about 100k parts it overflows the stack. */
function concatAll(parts: readonly Uint8Array<ArrayBuffer>[]): Uint8Array<ArrayBuffer> {
  let total = 0
  for (const p of parts) total += p.length
  const result = new Uint8Array(total)
  let offset = 0
  for (const p of parts) {
    result.set(p, offset)
    offset += p.length
  }
  return result
}

/** The first `n` bytes of `parts` in a buffer of their own, and the bytes after them. */
function splitOwned(
  parts: readonly Uint8Array<ArrayBuffer>[],
  n: number,
): [bytes: Uint8Array<ArrayBuffer>, rest: Uint8Array<ArrayBuffer>] {
  const bytes = new Uint8Array(n)
  let offset = 0
  for (let i = 0; i < parts.length; i++) {
    const p = parts[i]!
    const take = Math.min(p.length, n - offset)
    bytes.set(p.subarray(0, take), offset)
    offset += take
    if (take < p.length) {
      const rest = parts.slice(i)
      rest[0] = p.subarray(take)
      return [bytes, rest.length === 1 ? rest[0] : concatAll(rest)]
    }
  }
  return [bytes, EMPTY]
}

/** Shared by Telefunc binary uploads and SSE requests: [u32 metadata length][metadata UTF-8][parts...] */
function encodeRequestEnvelope(metadataSerialized: string, parts: RequestEnvelopePart[]): Blob {
  const metadataBytes = textEncoder.encode(metadataSerialized)
  return new Blob([encodeU32(metadataBytes.length), metadataBytes, ...parts])
}

// ===== SSE requests =====

/** The metadata header that opens every SSE POST. Its `kind`:
 *  - `batch`: short outbox batch POST. Body ends quickly, so the server defers `reconciled`
 *    to body-end — dispatched frames lift each channel's `_lastClientSeq` first, giving
 *    accurate `lastSeq` numbers.
 *  - `streamResponse`: opens the server→client `text/event-stream` downstream wire.
 *  - `streamRequest`: the long-lived client→server upload POST. Its body never ends, so the
 *    server emits `reconciled` inline instead of deferring.
 *  - `close`: the page leaves for good, so the server closes the wire as a WebSocket close would.
 *  - `leave`: the page left for good, so its session ends, and none of its attempts up to `attempt` takes it again;
 *    it names no wire, so it serves a page on any transport. */
type SseRequestMetadata =
  | { kind: 'batch' | 'streamResponse' | 'streamRequest' | 'close'; connId: string }
  | { kind: 'leave'; sessionId: string; attempt: number }

/** A page's connId and session id are UUIDs: anything far longer is no page's. */
const PAGE_ID_MAX_LENGTH = 128

/** On the wire, a kind other than `batch` or `leave` is its name set to `true`. */
const SSE_REQUEST_FLAGS = ['streamResponse', 'streamRequest', 'close'] as const satisfies SseRequestMetadata['kind'][]

/** The metadata as the page builds it, in its wire shape: `{ connId }` for a `batch`, its kind set to `true` for the
 *  wire's others, `{ leave }` for a `leave`. */
type WireSseRequestMetadata =
  | { connId: string }
  | {
      [Kind in (typeof SSE_REQUEST_FLAGS)[number]]: { connId: string } & Record<Kind, true>
    }[(typeof SSE_REQUEST_FLAGS)[number]]
  | { leave: { sessionId: string; attempt: number } }

/** `[u32 length][metadata UTF-8]` — the wire header, shared by every POST kind. The
 *  streaming stream-request POST pushes this onto its body directly (its body can't be a
 *  one-shot Blob); the others hand it to `encodeSseRequest` with their frames appended. */
function encodeSseRequestMetadata(metadata: WireSseRequestMetadata): Uint8Array<ArrayBuffer> {
  const bytes = textEncoder.encode(JSON.stringify(metadata))
  const out = new Uint8Array(U32_SIZE + bytes.byteLength)
  writeU32(out, 0, bytes.byteLength)
  out.set(bytes, U32_SIZE)
  return out
}

/** A POST's body: its metadata, then `frames` length-prefixed after `head`, in a Blob that takes the frames as they
 *  are: a batch POST of a window's worth isn't copied into one buffer first. `head`: the first frames,
 *  length-prefixed already. */
function encodeSseRequest(metadata: WireSseRequestMetadata, frames?: Uint8Array<ArrayBuffer>[], head?: Blob): Blob {
  const header = encodeSseRequestMetadata(metadata)
  return new Blob(frames ? [header, encodeLengthPrefixedBlob(frames, head)] : [header])
}

/** `frames` length-prefixed after `head`, in a Blob that takes them as they are. */
function encodeLengthPrefixedBlob(frames: Uint8Array<ArrayBuffer>[], head?: Blob): Blob {
  const parts: (Blob | Uint8Array<ArrayBuffer>)[] = head ? [head] : []
  if (frames.length === 0) return new Blob(parts)
  const lengths = new Uint8Array(U32_SIZE * frames.length)
  for (let i = 0; i < frames.length; i++) {
    const frame = frames[i]!
    const at = U32_SIZE * i
    writeU32(lengths, at, frame.byteLength)
    parts.push(lengths.subarray(at, at + U32_SIZE), frame)
  }
  return new Blob(parts)
}

function parseSseRequestMetadata(value: unknown): SseRequestMetadata {
  assertProtocol(isObject(value), 'SSE request metadata is not an object')
  const { connId, leave } = value
  if (leave !== undefined) {
    assertProtocol(isObject(leave), 'SSE leave is not an object')
    const { sessionId, attempt } = leave
    assertProtocol(isPageId(sessionId), 'SSE leave sessionId')
    assertProtocol(
      typeof attempt === 'number' && Number.isInteger(attempt) && attempt >= 0 && attempt <= 0xffffffff,
      'SSE leave attempt',
    )
    return { kind: 'leave', sessionId, attempt }
  }
  assertProtocol(isPageId(connId), 'SSE request connId')
  let kind: 'batch' | (typeof SSE_REQUEST_FLAGS)[number] = 'batch'
  for (const flag of SSE_REQUEST_FLAGS) {
    if (value[flag] !== true) continue
    assertProtocol(kind === 'batch', 'SSE request of two kinds')
    kind = flag
  }
  return { connId, kind }
}

function isPageId(value: unknown): value is string {
  return typeof value === 'string' && value.length > 0 && value.length <= PAGE_ID_MAX_LENGTH
}

// ===== Indexed frame (streaming multiplexing) =====
// Wire format: [u32 body_len][u8 tag][u32 index][payload]
// body_len covers the tag, the index and the payload (excludes the u32 length prefix itself)

const INDEX_BYTES = 1 + U32_SIZE // u8 tag, u32 stream index

/** `tag`: what the payload is of its stream, as on a stream's channel (`PUMP_TAG`): a chunk, a part of one, or its end. */
function encodeIndexedFrame(index: number, tag: number, payload: Uint8Array): Uint8Array<ArrayBuffer> {
  const bodyLen = INDEX_BYTES + payload.byteLength
  const frame = new Uint8Array(U32_SIZE + bodyLen)
  writeU32(frame, 0, bodyLen)
  frame[U32_SIZE] = tag
  writeU32(frame, U32_SIZE + 1, index)
  frame.set(payload, U32_SIZE + INDEX_BYTES)
  return frame
}

/** Decode the body of an indexed frame (after the 4-byte length prefix has been read). */
function decodeIndexedFrame(frameBody: Uint8Array<ArrayBuffer>): {
  tag: number
  index: number
  payload: Uint8Array<ArrayBuffer>
} {
  assertProtocol(frameBody.length >= INDEX_BYTES, 'inline stream frame shorter than its tag and index')
  return { tag: frameBody[0]!, index: decodeU32(frameBody, 1), payload: frameBody.subarray(INDEX_BYTES) }
}

/** A decoded indexed frame's `payload` in a buffer the app may transfer: copied unless its buffer holds nothing but
 *  the payload and its own frame's header. */
function ownIndexedPayload(payload: Uint8Array<ArrayBuffer>): Uint8Array<ArrayBuffer> {
  const alone =
    payload.byteOffset <= U32_SIZE + INDEX_BYTES &&
    payload.byteOffset + payload.byteLength === payload.buffer.byteLength
  return alone ? payload : payload.slice()
}
