export {
  ACK_STATUS,
  PIECE_KIND,
  RECEIPT_ROW_BYTES,
  RECEIPT_RELEASE_BYTES,
  RECEIPT_RELEASED_FLAG,
  receiptHeadBytes,
  receiptReqBytes,
  encode,
  MESSAGE_FRAME_OVERHEAD_MAX_BYTES,
  PUBLISH_FRAME_OVERHEAD_MAX_BYTES,
  PUBLISH_BINARY_FRAME_OVERHEAD_BYTES,
  isOneFrame,
  messageFrames,
  writeMessageFrame,
  lengthBytes,
  decode,
  decodeClientFrame,
  isSequencedFrame,
  isCloseOutcomeFrame,
  tellsLastRead,
  channelOf,
}
export type {
  AckResultStatus,
  DecodedFrame,
  ChannelFrame,
  ChannelCtrlFrame,
  ChannelDataFrame,
  SequencedFrame,
  PieceKind,
  GrantRow,
  Receipt,
  ReceiptTiming,
  ReceiptReq,
  Demand,
  SequencedEncoder,
}

import {
  HEADER,
  SEQ_OFFSET,
  writeHeader,
  writeU16,
  writeU32,
  writeU64,
  readTag,
  readU16,
  readU32,
  readU64,
} from './header.js'
import { TAG, WIRE_ERROR_CODE, carriesBytes, isSequencedTag, isWireCtrlTag, type WireErrorCode } from './tags.js'
import {
  parseJsonPayload,
  parsePreparePayload,
  parseReconcilePayload,
  type PreparePayload,
  type ReadyPayload,
  type ReconcilePayload,
  type ReconciledPayload,
  type Want,
} from './payloads.js'
import {
  PUBLISH_BINARY_HEADER,
  decodePublishBinary,
  decodePublishText,
  encodePublishText,
  writePublishBinaryInfo,
  type WirePublishInfo,
} from './publishInfo.js'
import { ProtocolViolationError, assertProtocol } from './protocolViolation.js'
import { textDecoder, textEncoder } from './envelope.js'
import { MAX_CHANNELS_PER_CONNECTION } from '../constants.js'

/** A PIECE's u32 ahead of its bytes: its frame's kind in the top two bits, its frame's bytes below. */
const PIECE_PREFIX = 4
const PIECE_TOTAL_MASK = 0x3fffffff
/** A RECEIPT's grant row: u16 ix, u32 last complete seq, u32 byte limit, u32 message limit. */
const RECEIPT_ROW_BYTES = 14
const RECEIPT_TIMING_BYTES = 12
const RECEIPT_SPAN_BYTES = 8
/** A RECEIPT's released channels: a u16 count, then a u16 ix each. */
const RECEIPT_RELEASE_BYTES = 2
/** A RECEIPT's flag bit for the channels its sender let go. */
const RECEIPT_RELEASED_FLAG = 4
/** A RECEIPT_REQ's demand row: u16 ix, u8 the credit axes that held its data back. */
const DEMAND_ROW_BYTES = 3
/** An ACK_RES's `ackedSeq` and status. */
const ACK_RES_PREFIX = 9
/** The most a frame adds to a channel message or its ack answer: an ACK_RES's header and prefix. */
const MESSAGE_FRAME_OVERHEAD_MAX_BYTES = HEADER + ACK_RES_PREFIX
/** The most a frame adds to a text publish: its header and its info, whose two numbers take at most 25 characters each
 *  in their shortest decimal, and its two separators. */
const PUBLISH_FRAME_OVERHEAD_MAX_BYTES = HEADER + 2 * 25 + 2
/** What a frame adds to a binary publish: its header and its info. */
const PUBLISH_BINARY_FRAME_OVERHEAD_BYTES = HEADER + PUBLISH_BINARY_HEADER

/** What a PIECE's frame is: a channel's own, a route and its frame (a PUBLISH_TO's or a lossy send's), or the wire's. */
const PIECE_KIND = { CHANNEL: 0, ROUTED: 1, CONTROL: 2 } as const
type PieceKind = (typeof PIECE_KIND)[keyof typeof PIECE_KIND]

/** A channel's grant: the last seq it has whole, and its cumulative byte and message limits (mod 2^32). */
type GrantRow = { ix: number; lastSeq: number; byteLimit: number; msgLimit: number }

/** When the newest mark a RECEIPT names arrived and when the RECEIPT went, in whole ms of the receiver's clock (mod
 *  2^32); with a span, the µs between an earlier mark's arrival, read apart from it, and the newest's. */
type ReceiptTiming = {
  mark: number
  arrivedMs: number
  writtenMs: number
  span: { mark: number; us: number } | null
}

/** `frontier`: the bytes the receiver read of the wire (mod 2^32). `released`: the channels its
 *  sender let go since its last receipt, which the other end may let go of too. */
type Receipt = {
  frontier: number
  timing: ReceiptTiming | null
  released: number[]
  rows: GrantRow[]
}

/** A sender's credit its peer holds back: its round in µs (0: unmeasured), and per channel, bit 0 bytes and bit 1
 *  messages. */
type Demand = { roundUs: number; rows: { ix: number; axes: number }[] }

/** A mark: with a demand, the sender waits on its receipt; with `sentMs`, the sender's clock as
 *  it went (mod 2^32), it rides, and its receipt goes with whatever the receiver sends next. */
type ReceiptReq = { mark: number; demand: Demand | null; sentMs: number | null }

/** Ack result outcome on the wire — same byte value in memory and on the wire.
 *  - `OK`: `text` is the serialized ack value.
 *  - `ERROR`: a generic listener/channel error; `text` is the user-facing message.
 *  - `ABORT`: `text` is the serialized abort value.
 *  - `SHIELD_ERROR`: a shield validator rejected the data/ack; `text` is
 *    the validator message. Kept distinct from `ERROR` so the receiving
 *    side can throw `ShieldValidationError`.
 *  - `OVERFLOW`: the server couldn't hold the page's ack request or its answer, with
 *    no `text`; or a full buffer refused a publish, and `text` says why. The
 *    publisher throws `ChannelOverflowError`. */
const ACK_STATUS = {
  OK: 0x00 as const,
  ERROR: 0x01 as const,
  ABORT: 0x02 as const,
  SHIELD_ERROR: 0x03 as const,
  OVERFLOW: 0x04 as const,
}

type AckResultStatus = (typeof ACK_STATUS)[keyof typeof ACK_STATUS]

// ===== Decoded frame =====

/** `bytes`: the whole frame, what flow control counts, so an empty message counts too. */
type ChannelDataFrame = { index: number; seq: number; bytes: number } & (
  | { tag: typeof TAG.TEXT; text: string }
  | { tag: typeof TAG.BINARY; data: Uint8Array }
  | { tag: typeof TAG.TEXT_ACK_REQ; text: string }
  | { tag: typeof TAG.BINARY_ACK_REQ; data: Uint8Array }
  | { tag: typeof TAG.ACK_RES; ackedSeq: number; status: AckResultStatus; text: string }
  | { tag: typeof TAG.PUBLISH; text: string; info: WirePublishInfo }
  | { tag: typeof TAG.PUBLISH_ACK_REQ; text: string }
  | { tag: typeof TAG.PUBLISH_BINARY; data: Uint8Array; info: WirePublishInfo }
  | { tag: typeof TAG.PUBLISH_BINARY_ACK_REQ; data: Uint8Array }
  | { tag: typeof TAG.PUBLISH_TO }
)

type ChannelCtrlFrame =
  | { tag: typeof TAG.CLOSE; index: number; seq: number; timeoutMs: number }
  | { tag: typeof TAG.CLOSE_ACK; index: number; seq: number; lastSeq: number }
  | { tag: typeof TAG.CLOSE_DONE; index: number; seq: number; lastSeq: number }
  | { tag: typeof TAG.ABORT; index: number; seq: number; abortValue: string }
  | { tag: typeof TAG.ERROR; index: number; seq: number; reason: number }
  | { tag: typeof TAG.WANT; index: number; want: Want }
  | { tag: typeof TAG.WANTED; index: number; version: number }
  /** `lastSeq` is null when the channel wasn't attached. */
  | { tag: typeof TAG.ATTACH_RESULT; index: number; lastSeq: number | null }

/** Frames that carry an `index` (channel ix) — both data and per-channel ctrl. */
type ChannelFrame = ChannelDataFrame | ChannelCtrlFrame

type SequencedFrame =
  | ChannelDataFrame
  | Extract<
      ChannelCtrlFrame,
      { tag: typeof TAG.CLOSE | typeof TAG.CLOSE_ACK | typeof TAG.CLOSE_DONE | typeof TAG.ABORT | typeof TAG.ERROR }
    >

type WireCtrlFrame =
  | { tag: typeof TAG.PING }
  | { tag: typeof TAG.PONG }
  | { tag: typeof TAG.FIN }
  | { tag: typeof TAG.END; refusal: string }
  | { tag: typeof TAG.RECONCILE; payload: ReconcilePayload }
  | { tag: typeof TAG.BARRIER; attempt: number }
  | { tag: typeof TAG.RECONCILED; payload: ReconciledPayload }
  | { tag: typeof TAG.STREAM_REQUEST_OPEN_ACK; uploadIndex: number }
  | { tag: typeof TAG.RECONCILE_TAKEN }
  | { tag: typeof TAG.PREPARE; payload: PreparePayload }
  /** `payload` null: the bare READY that says the upgrade committed. */
  | { tag: typeof TAG.READY; payload: ReadyPayload | null }
  /** `piece`: empty where its bytes are the WebSocket message that follows. */
  | { tag: typeof TAG.PIECE; route: number; routeSeq: number; kind: PieceKind; total: number; piece: Uint8Array }
  | ({ tag: typeof TAG.RECEIPT } & Receipt)
  | ({ tag: typeof TAG.RECEIPT_REQ } & ReceiptReq)

type DecodedFrame = ChannelFrame | WireCtrlFrame

/** What a replay holds: data, and the closing frames. */
function isSequencedFrame(frame: DecodedFrame): frame is SequencedFrame {
  return isSequencedTag(frame.tag)
}

// ===== Encode =====

function encodeTextFrame(tag: number, index: number, text: string, seq: number): Uint8Array<ArrayBuffer> {
  const payload = textEncoder.encode(text)
  const frame = new Uint8Array(HEADER + payload.byteLength)
  writeHeader(frame, tag, index, seq)
  frame.set(payload, HEADER)
  return frame
}

function encodeBinaryFrame(tag: number, index: number, data: Uint8Array, seq: number): Uint8Array<ArrayBuffer> {
  const frame = new Uint8Array(HEADER + data.byteLength)
  writeHeader(frame, tag, index, seq)
  frame.set(data, HEADER)
  return frame
}

function encodeBareFrame(tag: number, index = 0, seq = 0): Uint8Array<ArrayBuffer> {
  const frame = new Uint8Array(HEADER)
  writeHeader(frame, tag, index, seq)
  return frame
}

/** A frame whose payload is one u32 (mod 2^32). */
function encodeU32Frame(tag: number, index: number, value: number, seq: number): Uint8Array<ArrayBuffer> {
  const frame = new Uint8Array(HEADER + 4)
  writeHeader(frame, tag, index, seq)
  writeU32(frame, HEADER, value)
  return frame
}

function encodeJsonFrame(tag: number, payload: unknown): Uint8Array<ArrayBuffer> {
  const json = textEncoder.encode(JSON.stringify(payload))
  const frame = new Uint8Array(HEADER + json.byteLength)
  writeHeader(frame, tag, 0, 0)
  frame.set(json, HEADER)
  return frame
}

/** A RECEIPT's bytes ahead of its releases and rows: its header, its flags, and its timing and
 *  span where it has them. */
function receiptHeadBytes(timed: boolean, spanned: boolean): number {
  let bytes = HEADER + 1
  if (timed) bytes += RECEIPT_TIMING_BYTES
  if (spanned) bytes += RECEIPT_SPAN_BYTES
  return bytes
}

/** The bytes of a RECEIPT_REQ whose demand names `rows` channels. */
function receiptReqBytes(rows: number): number {
  return HEADER + 4 + DEMAND_ROW_BYTES * rows
}

/** Writes a RECEIPT's timing and its span, where it has them, at `offset`; returns the offset
 *  past them. */
function writeReceiptTiming(frame: Uint8Array, offset: number, timing: ReceiptTiming | null): number {
  if (!timing) return offset
  writeU32(frame, offset, timing.mark)
  writeU32(frame, offset + 4, timing.arrivedMs)
  writeU32(frame, offset + 8, timing.writtenMs)
  offset += RECEIPT_TIMING_BYTES
  if (!timing.span) return offset
  writeU32(frame, offset, timing.span.mark)
  writeU32(frame, offset + 4, timing.span.us)
  return offset + RECEIPT_SPAN_BYTES
}

/** Writes a RECEIPT's released channels, where it has any, at `offset`; returns the offset past
 *  them. */
function writeReleased(frame: Uint8Array, offset: number, released: number[]): number {
  if (released.length === 0) return offset
  writeU16(frame, offset, released.length)
  offset += RECEIPT_RELEASE_BYTES
  for (const ix of released) {
    writeU16(frame, offset, ix)
    offset += RECEIPT_RELEASE_BYTES
  }
  return offset
}

/** An encoder of a sequenced frame of `data`, as `encode.text`: the sender passes it by reference, so a send builds no
 *  closure. */
type SequencedEncoder<T> = (index: number, data: T, seq: number) => Uint8Array<ArrayBuffer>

const encode = {
  text: (index: number, text: string, seq: number) => encodeTextFrame(TAG.TEXT, index, text, seq),
  /** A publish's body, which names no channel: `publishTo` goes ahead of it on each subscriber's wire. */
  publish: (text: string, info: WirePublishInfo) => encodeTextFrame(TAG.PUBLISH, 0, encodePublishText(text, info), 0),
  publishAckReq: (index: number, text: string, seq: number) => encodeTextFrame(TAG.PUBLISH_ACK_REQ, index, text, seq),
  textAckReq: (index: number, text: string, seq: number) => encodeTextFrame(TAG.TEXT_ACK_REQ, index, text, seq),

  binary: (index: number, data: Uint8Array, seq: number) => encodeBinaryFrame(TAG.BINARY, index, data, seq),
  /** A binary publish's body, as `publish`. */
  publishBinary(data: Uint8Array, info: WirePublishInfo): Uint8Array<ArrayBuffer> {
    const frame = new Uint8Array(HEADER + PUBLISH_BINARY_HEADER + data.byteLength)
    writeHeader(frame, TAG.PUBLISH_BINARY, 0, 0)
    writePublishBinaryInfo(frame, HEADER, info)
    frame.set(data, HEADER + PUBLISH_BINARY_HEADER)
    return frame
  },
  publishTo: (index: number, seq: number) => encodeBareFrame(TAG.PUBLISH_TO, index, seq),
  publishBinaryAckReq: (index: number, data: Uint8Array, seq: number) =>
    encodeBinaryFrame(TAG.PUBLISH_BINARY_ACK_REQ, index, data, seq),
  binaryAckReq: (index: number, data: Uint8Array, seq: number) =>
    encodeBinaryFrame(TAG.BINARY_ACK_REQ, index, data, seq),

  /** Wire: [header][u64 ackedSeq][u8 status][result bytes...]
   *  `ownSeq` — this frame's own replay sequence number.
   *  `ackedSeq` — the seq of the ACK_REQ frame being acknowledged. */
  ackRes(
    index: number,
    ownSeq: number,
    ackedSeq: number,
    result: string,
    status: AckResultStatus = ACK_STATUS.OK,
  ): Uint8Array<ArrayBuffer> {
    const payload = textEncoder.encode(result)
    const frame = new Uint8Array(HEADER + ACK_RES_PREFIX + payload.byteLength)
    writeHeader(frame, TAG.ACK_RES, index, ownSeq)
    writeU64(frame, HEADER, ackedSeq)
    frame[HEADER + 8] = status
    frame.set(payload, HEADER + ACK_RES_PREFIX)
    return frame
  },

  // ── Wire-level ctrls ──
  ping: () => encodeBareFrame(TAG.PING),
  pong: () => encodeBareFrame(TAG.PONG),
  fin: () => encodeBareFrame(TAG.FIN),
  end: (refusal: string) => encodeTextFrame(TAG.END, 0, refusal, 0),
  reconcile: (payload: ReconcilePayload) => encodeJsonFrame(TAG.RECONCILE, payload),
  /** Wire: [header seq=attempt]. */
  barrier: (attempt: number) => encodeBareFrame(TAG.BARRIER, 0, attempt),
  reconciled: (payload: ReconciledPayload) => encodeJsonFrame(TAG.RECONCILED, payload),
  streamRequestOpenAck: (uploadIndex = 0) => encodeBareFrame(TAG.STREAM_REQUEST_OPEN_ACK, 0, uploadIndex),
  reconcileTaken: () => encodeBareFrame(TAG.RECONCILE_TAKEN),
  prepare: (payload: PreparePayload) => encodeJsonFrame(TAG.PREPARE, payload),
  ready: (payload: ReadyPayload) => encodeJsonFrame(TAG.READY, payload),
  committed: () => encodeBareFrame(TAG.READY),
  /** Wire: [header ix=route, seq=routeSeq][u32 kind << 30 | total][piece]; with no `piece`, the descriptor alone, whose
   *  bytes go as the WebSocket message that follows it. */
  piece(route: number, routeSeq: number, kind: PieceKind, total: number, piece?: Uint8Array): Uint8Array<ArrayBuffer> {
    const frame = new Uint8Array(HEADER + PIECE_PREFIX + (piece?.byteLength ?? 0))
    writeHeader(frame, TAG.PIECE, route, routeSeq)
    writeU32(frame, HEADER, ((kind << 30) | total) >>> 0)
    if (piece) frame.set(piece, HEADER + PIECE_PREFIX)
    return frame
  },
  /** Wire: [header seq=frontier][u8 flags][timing: u32 mark, u32 arrivedMs, u32 writtenMs][span: u32 mark, u32 us]
   *  [released: u16 n, n × u16 ix]([u16 ix][u32 lastSeq][u32 byteLimit][u32 msgLimit])* */
  receipt({ frontier, timing, released, rows }: Receipt): Uint8Array<ArrayBuffer> {
    const span = timing?.span ?? null
    let releasedBytes = 0
    if (released.length > 0) releasedBytes = RECEIPT_RELEASE_BYTES * (1 + released.length)
    const head = receiptHeadBytes(timing !== null, span !== null) + releasedBytes
    const frame = new Uint8Array(head + RECEIPT_ROW_BYTES * rows.length)
    writeHeader(frame, TAG.RECEIPT, 0, frontier)
    let flags = 0
    if (timing) flags |= 1
    if (span) flags |= 2
    if (releasedBytes > 0) flags |= RECEIPT_RELEASED_FLAG
    frame[HEADER] = flags
    let offset = writeReceiptTiming(frame, HEADER + 1, timing)
    offset = writeReleased(frame, offset, released)
    for (const row of rows) {
      writeU16(frame, offset, row.ix)
      writeU32(frame, offset + 2, row.lastSeq)
      writeU32(frame, offset + 6, row.byteLimit)
      writeU32(frame, offset + 10, row.msgLimit)
      offset += RECEIPT_ROW_BYTES
    }
    return frame
  },
  /** Wire: [header seq=mark], then with a demand [u32 roundUs]([u16 ix][u8 axes])*: no rows asks for room. */
  receiptReq(mark: number, demand: Demand | null = null): Uint8Array<ArrayBuffer> {
    const rows = demand?.rows ?? []
    let bytes = HEADER
    if (demand) bytes = receiptReqBytes(rows.length)
    const frame = new Uint8Array(bytes)
    writeHeader(frame, TAG.RECEIPT_REQ, 0, mark)
    if (!demand) return frame
    writeU32(frame, HEADER, demand.roundUs)
    let offset = HEADER + 4
    for (const { ix, axes } of rows) {
      writeU16(frame, offset, ix)
      frame[offset + 2] = axes
      offset += DEMAND_ROW_BYTES
    }
    return frame
  },
  /** Wire: [header index=1 seq=mark][u32 sentMs]: a mark that rides. */
  ridingReceiptReq(mark: number, sentMs: number): Uint8Array<ArrayBuffer> {
    return encodeU32Frame(TAG.RECEIPT_REQ, 1, sentMs, mark)
  },
  // ── Per-channel ctrls ──
  close(index: number, timeoutMs: number, seq: number): Uint8Array<ArrayBuffer> {
    return encodeU32Frame(TAG.CLOSE, index, timeoutMs, seq)
  },
  /** Wire: [header][u32 lastSeq], the last seq its sender read on the channel, as a grant row
   *  carries it. */
  closeAck(index: number, lastSeq: number, seq: number): Uint8Array<ArrayBuffer> {
    return encodeU32Frame(TAG.CLOSE_ACK, index, lastSeq, seq)
  },
  /** Wire: [header][u32 lastSeq], as CLOSE_ACK. */
  closeDone(index: number, lastSeq: number, seq: number): Uint8Array<ArrayBuffer> {
    return encodeU32Frame(TAG.CLOSE_DONE, index, lastSeq, seq)
  },
  abort: (index: number, abortValue: string, seq: number) => encodeTextFrame(TAG.ABORT, index, abortValue, seq),
  error(index: number, reason: WireErrorCode, seq: number): Uint8Array<ArrayBuffer> {
    const frame = new Uint8Array(HEADER + 1)
    writeHeader(frame, TAG.ERROR, index, seq)
    frame[HEADER] = reason
    return frame
  },
  /** Wire: [header][u8 attached][u32 lastSeq] */
  attachResult(index: number, lastSeq: number | null): Uint8Array<ArrayBuffer> {
    const frame = new Uint8Array(HEADER + 5)
    writeHeader(frame, TAG.ATTACH_RESULT, index, 0)
    frame[HEADER] = lastSeq === null ? 0 : 1
    writeU32(frame, HEADER + 1, lastSeq ?? 0)
    return frame
  },
  /** `parts`, where it has some, follows as JSON. */
  want(index: number, { version, text, binary, parts }: Want): Uint8Array<ArrayBuffer> {
    let json: Uint8Array | null = null
    if (parts !== undefined) json = textEncoder.encode(JSON.stringify(parts))
    const frame = new Uint8Array(HEADER + 5 + (json?.byteLength ?? 0))
    writeHeader(frame, TAG.WANT, index, 0)
    writeU32(frame, HEADER, version)
    frame[HEADER + 4] = (text ? 1 : 0) | (binary ? 2 : 0)
    if (json !== null) frame.set(json, HEADER + 5)
    return frame
  },
  wanted: (index: number, version: number) => encodeU32Frame(TAG.WANTED, index, version, 0),
}

// ===== Decode =====

/** The bytes of every frame of `tag`, 0 where they vary. */
function fixedBytes(tag: number): number {
  return FIXED_BYTES[tag] ?? 0
}

const FIXED_BYTES: Partial<Record<number, number>> = {
  [TAG.PING]: HEADER,
  [TAG.PONG]: HEADER,
  [TAG.FIN]: HEADER,
  [TAG.BARRIER]: HEADER,
  [TAG.PUBLISH_TO]: HEADER,
  [TAG.STREAM_REQUEST_OPEN_ACK]: HEADER,
  [TAG.RECONCILE_TAKEN]: HEADER,
  [TAG.CLOSE]: HEADER + 4,
  [TAG.CLOSE_ACK]: HEADER + 4,
  [TAG.CLOSE_DONE]: HEADER + 4,
  [TAG.ERROR]: HEADER + 1,
  [TAG.WANTED]: HEADER + 4,
  [TAG.ATTACH_RESULT]: HEADER + 5,
}

/** The bytes of the LENGTH a frame of `tag` needs ahead of it when another follows it in its message: 0 where its
 *  tag fixes its bytes. */
function lengthBytes(tag: number): number {
  return fixedBytes(tag) === 0 ? HEADER : 0
}

/** Write a frame and its LENGTH prefix if another frame follows and its tag does not specify its size. */
function writeMessageFrame(message: Uint8Array, at: number, frame: Uint8Array, hasNext: boolean): number {
  const tag = frame[0]
  if (hasNext && (tag === undefined || lengthBytes(tag) > 0)) {
    writeHeader(message, TAG.LENGTH, 0, frame.byteLength, at)
    at += HEADER
  }
  message.set(frame, at)
  return at + frame.byteLength
}

/** Whether a transport message holds one frame. */
function isOneFrame(message: Uint8Array): boolean {
  const tag = readTag(message)
  const bytes = fixedBytes(tag)
  return tag !== TAG.LENGTH && (bytes === 0 || message.byteLength <= bytes)
}

/** The frames of a message of several, read only as each is taken: a copy where its bytes outlive the message
 *  (`carriesBytes`; a `Buffer`'s `slice` is a view), else a view, which a piece's receiver copies from. */
function* messageFrames(message: Uint8Array<ArrayBuffer>): Generator<Uint8Array<ArrayBuffer>, undefined> {
  const end = message.byteLength
  for (let at = 0; at < end; ) {
    const tag = message[at] as number
    let bytes = fixedBytes(tag)
    if (tag === TAG.LENGTH) {
      assertProtocol(end - at > HEADER, 'LENGTH last in its message')
      bytes = readU32(message, at + SEQ_OFFSET)
      at += HEADER
      assertProtocol(
        fixedBytes(message[at] as number) === 0 && bytes >= HEADER && end - at > bytes,
        'LENGTH of no frame',
      )
    } else if (bytes === 0 || end - at <= bytes) {
      // The last frame, which takes the rest of the message.
      bytes = end - at
    }
    const frame = message.subarray(at, at + bytes)
    yield carriesBytes(frame[0]) ? new Uint8Array(frame) : frame
    at += bytes
  }
}

/** A frame that answers a close or ends it: CLOSE_ACK, CLOSE_DONE, or the ERROR of a close that timed out. The CLOSE that
 *  begins it is not one. */
function isCloseOutcomeFrame(frame: Uint8Array): boolean {
  const tag = readTag(frame)
  if (tag === TAG.ERROR) return frame[HEADER] === WIRE_ERROR_CODE.CLOSE_TIMED_OUT
  return tag === TAG.CLOSE_ACK || tag === TAG.CLOSE_DONE
}

/** A frame that tells the last seq its sender read on its channel. */
function tellsLastRead<F extends DecodedFrame>(
  frame: F,
): frame is Extract<F, { tag: typeof TAG.CLOSE_ACK | typeof TAG.CLOSE_DONE }> {
  return frame.tag === TAG.CLOSE_ACK || frame.tag === TAG.CLOSE_DONE
}

/** The channel a frame is on, from its header alone: none for a frame of the connection's own, or for one too short to
 *  have a header. */
function channelOf(raw: Uint8Array): number | undefined {
  const tag = readTag(raw)
  return tag !== 0 && !isWireCtrlTag(tag) && raw.byteLength >= HEADER ? readU16(raw, 1) : undefined
}

/** A RECEIPT_REQ's demand: its round, then a row per channel, each channel once. */
function decodeDemand(payload: Uint8Array): Demand {
  const tail = payload.length - 4
  assertProtocol(tail >= 0 && tail % DEMAND_ROW_BYTES === 0, 'RECEIPT_REQ payload')
  assertProtocol(tail / DEMAND_ROW_BYTES <= MAX_CHANNELS_PER_CONNECTION, 'RECEIPT_REQ over the channel cap')
  const rows: Demand['rows'] = []
  const seen = new Set<number>()
  for (let offset = 4; offset < payload.length; offset += DEMAND_ROW_BYTES) {
    const ix = readU16(payload, offset)
    const axes = payload[offset + 2] as number
    assertProtocol(!seen.has(ix), 'RECEIPT_REQ names a channel twice')
    assertProtocol(axes >= 1 && axes <= 3, `RECEIPT_REQ axes ${axes}`)
    seen.add(ix)
    rows.push({ ix, axes })
  }
  return { roundUs: readU32(payload, 0), rows }
}

function decode(frame: Uint8Array): DecodedFrame {
  assertProtocol(frame.length >= HEADER, 'frame too short')
  const tag = frame[0] as number
  const index = readU16(frame, 1)
  const seq = isSequencedTag(tag) ? readU32(frame, SEQ_OFFSET) : 0
  const payload = frame.subarray(HEADER)

  const bytes = frame.byteLength

  switch (tag) {
    case TAG.TEXT:
      return { tag: TAG.TEXT, index, seq, bytes, text: textDecoder.decode(payload) }
    case TAG.BINARY:
      return { tag: TAG.BINARY, index, seq, bytes, data: payload }
    case TAG.TEXT_ACK_REQ:
      return { tag: TAG.TEXT_ACK_REQ, index, seq, bytes, text: textDecoder.decode(payload) }
    case TAG.BINARY_ACK_REQ:
      return { tag: TAG.BINARY_ACK_REQ, index, seq, bytes, data: payload }
    case TAG.PUBLISH: {
      const { text, info } = decodePublishText(textDecoder.decode(payload))
      return { tag: TAG.PUBLISH, index, seq, bytes, text, info }
    }
    case TAG.PUBLISH_ACK_REQ:
      return { tag: TAG.PUBLISH_ACK_REQ, index, seq, bytes, text: textDecoder.decode(payload) }
    case TAG.PUBLISH_BINARY: {
      const { data, info } = decodePublishBinary(payload)
      return { tag: TAG.PUBLISH_BINARY, index, seq, bytes, data, info }
    }
    case TAG.PUBLISH_BINARY_ACK_REQ:
      return { tag: TAG.PUBLISH_BINARY_ACK_REQ, index, seq, bytes, data: payload }
    case TAG.PUBLISH_TO:
      return { tag: TAG.PUBLISH_TO, index, seq, bytes }
    case TAG.ACK_RES: {
      assertProtocol(payload.length >= ACK_RES_PREFIX, 'ACK_RES payload too short')
      const ackedSeq = readU64(payload, 0)
      const status = payload[8] as number
      assertProtocol(
        status === ACK_STATUS.OK ||
          status === ACK_STATUS.ERROR ||
          status === ACK_STATUS.ABORT ||
          status === ACK_STATUS.SHIELD_ERROR ||
          status === ACK_STATUS.OVERFLOW,
        `ACK_RES unknown status ${status}`,
      )
      const text = textDecoder.decode(payload.subarray(ACK_RES_PREFIX))
      return { tag: TAG.ACK_RES, index, seq, bytes, ackedSeq, status, text }
    }

    case TAG.PING:
      assertProtocol(payload.length === 0, 'PING payload')
      return { tag: TAG.PING }
    case TAG.PONG:
      assertProtocol(payload.length === 0, 'PONG payload')
      return { tag: TAG.PONG }
    case TAG.FIN:
      return { tag: TAG.FIN }
    case TAG.END:
      return { tag: TAG.END, refusal: textDecoder.decode(payload) }
    // Client→server payloads are validated here, at the trust boundary; server→client ones are
    // trusted like every other payload our own server sends.
    case TAG.RECONCILE:
      return { tag: TAG.RECONCILE, payload: parseReconcilePayload(parseJsonPayload(payload)) }
    case TAG.BARRIER:
      assertProtocol(payload.length === 0, 'BARRIER payload')
      return { tag: TAG.BARRIER, attempt: readU32(frame, SEQ_OFFSET) }
    case TAG.RECONCILED:
      return { tag: TAG.RECONCILED, payload: parseJsonPayload(payload) as ReconciledPayload }
    case TAG.STREAM_REQUEST_OPEN_ACK:
      return { tag: TAG.STREAM_REQUEST_OPEN_ACK, uploadIndex: readU32(frame, SEQ_OFFSET) }
    case TAG.RECONCILE_TAKEN:
      return { tag: TAG.RECONCILE_TAKEN }
    case TAG.PREPARE:
      return { tag: TAG.PREPARE, payload: parsePreparePayload(parseJsonPayload(payload)) }
    case TAG.READY:
      return { tag: TAG.READY, payload: payload.length === 0 ? null : (parseJsonPayload(payload) as ReadyPayload) }
    case TAG.PIECE: {
      assertProtocol(payload.length >= PIECE_PREFIX, 'PIECE payload too short')
      const prefix = readU32(payload, 0)
      const kind = prefix >>> 30
      assertProtocol(kind !== 3, 'PIECE of a reserved kind')
      const routeSeq = readU32(frame, SEQ_OFFSET)
      const piece = payload.subarray(PIECE_PREFIX)
      return {
        tag: TAG.PIECE,
        route: index,
        routeSeq,
        kind: kind as PieceKind,
        total: prefix & PIECE_TOTAL_MASK,
        piece,
      }
    }
    case TAG.RECEIPT:
      return { tag: TAG.RECEIPT, ...decodeReceipt(frame, payload) }
    case TAG.RECEIPT_REQ: {
      const mark = readU32(frame, SEQ_OFFSET)
      assertProtocol(mark !== 0, 'RECEIPT_REQ of mark 0')
      assertProtocol(index <= 1, `RECEIPT_REQ index ${index}`)
      if (index === 1) {
        assertProtocol(payload.length === 4, 'riding RECEIPT_REQ payload')
        return { tag: TAG.RECEIPT_REQ, mark, demand: null, sentMs: readU32(payload, 0) }
      }
      if (payload.length === 0) return { tag: TAG.RECEIPT_REQ, mark, demand: null, sentMs: null }
      return { tag: TAG.RECEIPT_REQ, mark, demand: decodeDemand(payload), sentMs: null }
    }

    case TAG.CLOSE:
      assertProtocol(payload.length >= 4, 'CLOSE payload too short')
      return { tag: TAG.CLOSE, index, seq, timeoutMs: readU32(payload, 0) }
    case TAG.CLOSE_ACK:
      assertProtocol(payload.length >= 4, 'CLOSE_ACK payload too short')
      return { tag: TAG.CLOSE_ACK, index, seq, lastSeq: readU32(payload, 0) }
    case TAG.CLOSE_DONE:
      assertProtocol(payload.length >= 4, 'CLOSE_DONE payload too short')
      return { tag: TAG.CLOSE_DONE, index, seq, lastSeq: readU32(payload, 0) }
    case TAG.ABORT:
      return { tag: TAG.ABORT, index, seq, abortValue: textDecoder.decode(payload) }
    case TAG.ERROR:
      assertProtocol(payload.length >= 1, 'ERROR payload too short')
      return { tag: TAG.ERROR, index, seq, reason: payload[0] as number }
    case TAG.WANT: {
      assertProtocol(payload.length >= 5, 'WANT payload too short')
      const kinds = payload[4] as number
      const want: Want = {
        version: readU32(payload, 0),
        text: (kinds & 1) !== 0,
        binary: (kinds & 2) !== 0,
      }
      if (payload.length > 5) want.parts = parseJsonPayload(payload.subarray(5))
      return { tag: TAG.WANT, index, want }
    }
    case TAG.WANTED:
      assertProtocol(payload.length >= 4, 'WANTED payload too short')
      return { tag: TAG.WANTED, index, version: readU32(payload, 0) }
    case TAG.ATTACH_RESULT: {
      assertProtocol(payload.length >= 5, 'ATTACH_RESULT payload too short')
      const lastSeq = payload[0] === 1 ? readU32(payload, 1) : null
      return { tag: TAG.ATTACH_RESULT, index, lastSeq }
    }

    default:
      throw new ProtocolViolationError(`unknown wire frame tag ${tag}`)
  }
}

/** A RECEIPT's fields past its header, checked as its rows will be applied: a flags byte of
 *  bits 0 to 2, bit 1 only with bit 0, released channels within the cap and none twice, whole
 *  rows, no channel twice. */
function decodeReceipt(frame: Uint8Array, payload: Uint8Array): Receipt {
  assertProtocol(payload.length >= 1, 'RECEIPT payload too short')
  const flags = payload[0] as number
  assertProtocol((flags & ~7) === 0 && (flags & 3) !== 2, `RECEIPT flags ${flags}`)
  let offset = 1
  let timing: ReceiptTiming | null = null
  if (flags & 1) {
    assertProtocol(payload.length >= offset + RECEIPT_TIMING_BYTES, 'RECEIPT timing too short')
    const mark = readU32(payload, offset)
    timing = { mark, arrivedMs: readU32(payload, offset + 4), writtenMs: readU32(payload, offset + 8), span: null }
    offset += RECEIPT_TIMING_BYTES
  }
  if (timing && flags & 2) {
    assertProtocol(payload.length >= offset + RECEIPT_SPAN_BYTES, 'RECEIPT span too short')
    timing.span = { mark: readU32(payload, offset), us: readU32(payload, offset + 4) }
    offset += RECEIPT_SPAN_BYTES
  }
  const released: number[] = []
  if (flags & RECEIPT_RELEASED_FLAG) {
    assertProtocol(payload.length >= offset + RECEIPT_RELEASE_BYTES, 'RECEIPT released too short')
    const n = readU16(payload, offset)
    offset += RECEIPT_RELEASE_BYTES
    assertProtocol(n >= 1 && n <= MAX_CHANNELS_PER_CONNECTION, `RECEIPT releases ${n} channels`)
    const end = offset + RECEIPT_RELEASE_BYTES * n
    assertProtocol(payload.length >= end, 'RECEIPT released too short')
    const named = new Set<number>()
    while (offset < end) {
      const ix = readU16(payload, offset)
      assertProtocol(!named.has(ix), 'RECEIPT releases a channel twice')
      named.add(ix)
      released.push(ix)
      offset += RECEIPT_RELEASE_BYTES
    }
  }
  assertProtocol((payload.length - offset) % RECEIPT_ROW_BYTES === 0, 'RECEIPT rows')
  const rows: GrantRow[] = []
  const seen = new Set<number>()
  for (; offset < payload.length; offset += RECEIPT_ROW_BYTES) {
    const ix = readU16(payload, offset)
    assertProtocol(!seen.has(ix), 'RECEIPT names a channel twice')
    seen.add(ix)
    const lastSeq = readU32(payload, offset + 2)
    rows.push({ ix, lastSeq, byteLimit: readU32(payload, offset + 6), msgLimit: readU32(payload, offset + 10) })
  }
  return { frontier: readU32(frame, SEQ_OFFSET), timing, released, rows }
}

const CLIENT_TAGS: ReadonlySet<number> = new Set([
  TAG.PING,
  TAG.PIECE,
  TAG.RECEIPT,
  TAG.RECEIPT_REQ,
  TAG.RECONCILE,
  TAG.BARRIER,
  TAG.PREPARE,
  TAG.TEXT,
  TAG.BINARY,
  TAG.TEXT_ACK_REQ,
  TAG.BINARY_ACK_REQ,
  TAG.ACK_RES,
  TAG.PUBLISH_ACK_REQ,
  TAG.PUBLISH_BINARY_ACK_REQ,
  TAG.CLOSE,
  TAG.CLOSE_ACK,
  TAG.CLOSE_DONE,
  TAG.ABORT,
  TAG.ERROR,
  TAG.WANT,
])

/** Server ingress: `decode` owns the frame's shape, this owns its direction, checked on
 *  the raw tag so a server-only frame is refused unparsed. Its size is checked before, on
 *  the raw bytes (`ChannelMux`'s `overBudget`). */
function decodeClientFrame(raw: Uint8Array<ArrayBuffer>): DecodedFrame {
  const tag = readTag(raw)
  assertProtocol(CLIENT_TAGS.has(tag), `client sent a server-only frame ${tag}`)
  const frame = decode(raw)
  // SSE reads can return a view of a chunk containing several frames. Retain only the binary payload.
  if (raw.byteOffset !== 0 || raw.byteLength !== raw.buffer.byteLength) {
    if (frame.tag === TAG.BINARY || frame.tag === TAG.BINARY_ACK_REQ || frame.tag === TAG.PUBLISH_BINARY_ACK_REQ) {
      frame.data = new Uint8Array(frame.data)
    }
  }
  return frame
}
