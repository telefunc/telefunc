export {
  TAG,
  WIRE_ERROR_CODE,
  isWireCtrlTag,
  isChannelCtrlTag,
  isClosingTag,
  isSequencedTag,
  isPublishBody,
  passesData,
  replayKindOf,
  carriesBytes,
  countsCredit,
}
export type { ReplayKind, WireErrorCode }

import { assert } from '../../utils/assert.js'

// Tag layout — sparse ranges so range checks classify:
//   0x01–0x0f  wire-level control (no ix; seq 0 except on a LENGTH and a WebSocket's PING, PONG and ANNOUNCE)
//   0x10–0x2f  data plane (carries seq, payload varies)
//   0x30–      per-channel control (carries ix; seq 0 except on the four closing frames), and past the full wire-level
//              range, PIECES_ACK_REQ, RECEIPT_REQ and RECEIPT (no ix)

const DATA_TAG_MIN = 0x10

const CHANNEL_CTRL_TAG_MIN = 0x30

const TAG = {
  // ─── Wire-level control (no ix) ───
  /** Client → server heartbeat: a `PingEntry` per closed attached channel; on a WebSocket, its seq is what it took. */
  PING: 0x01 as const,
  /** Server → client heartbeat: a `PongEntry` per channel the PING names; on a WebSocket, its seq is what it took. */
  PONG: 0x02 as const,
  /** Server → client on old transport after upgrade drain: signals last frame on this transport. */
  FIN: 0x03 as const,
  /** Client → server on every (re)connect, and as channels open. JSON payload (`ReconcilePayload`). */
  RECONCILE: 0x04 as const,
  /** Server → client after reconcile. JSON payload (`ReconciledPayload`). */
  RECONCILED: 0x05 as const,
  /** Server → client wire-probe ack. Sent over the SSE downstream after the long-lived
   *  client→server stream-request POST's metadata has been parsed: what the page writes on that POST from then on
   *  reaches the server as it is sent. Until it comes, the page sends in batch POSTs. */
  STREAM_REQUEST_OPEN_ACK: 0x06 as const,
  PREPARE: 0x07 as const,
  READY: 0x08 as const,
  /** Client → server on the OLD wire as its final frame: the same cursors as a RECONCILE, but
   *  addressed to the staged probe. Its own tag so the size cap lands on the raw bytes. */
  BARRIER: 0x09 as const,
  /** A frame's piece. Payload: u32 the frame's bytes, then the piece; an empty one has the next two acked at once. */
  PIECE: 0x0a as const,
  /** Payload: u32 bytes taken (mod 2^32), u32 ms it held the newest, u32 µs since the last ack's newest (0: none). */
  PIECES_ACK: 0x0b as const,
  /** The bytes of the frames that follow at once (see `pieces.ts`). Payload: u32; its seq: the floor in bytes/s. */
  ANNOUNCE: 0x0c as const,
  /** Goes ahead of a frame of no fixed size that another follows in its message. Its seq: that frame's bytes (see
   *  `messageFrames`). */
  LENGTH: 0x0d as const,
  /** Server → page, the event stream's last event: the end the server decided for the wire (`refusal.ts`'s `wireEnd`),
   *  as a WebSocket's close reason carries it. Payload: that value, in UTF-8. */
  END: 0x0e as const,
  /** Server → client on a WebSocket: the wire's RECONCILE arrived whole, and its RECONCILED follows. */
  RECONCILE_TAKEN: 0x0f as const,

  // ─── Data plane ───
  TEXT: 0x10 as const,
  BINARY: 0x11 as const,
  TEXT_ACK_REQ: 0x12 as const,
  BINARY_ACK_REQ: 0x13 as const,
  /** ACK response: `ackedSeq` whole, as it may come any number of seqs after its request, then the result. */
  ACK_RES: 0x14 as const,
  /** Replayable publish frame delivered to keyed-channel subscribers. */
  PUBLISH: 0x15 as const,
  /** Replayable keyed publish frame that requests an acknowledgement receipt. */
  PUBLISH_ACK_REQ: 0x16 as const,
  /** Replayable binary publish frame delivered to keyed-channel subscribers. */
  PUBLISH_BINARY: 0x17 as const,
  /** Replayable keyed binary publish frame that requests an acknowledgement receipt. */
  PUBLISH_BINARY_ACK_REQ: 0x18 as const,
  /** Goes right before a PUBLISH or PUBLISH_BINARY on a subscriber's wire and names that subscriber's channel and seq
   *  for it: the body is the same bytes for every subscriber, so its own index and seq are 0. */
  PUBLISH_TO: 0x19 as const,

  // ─── Per-channel control (carries ix) ───
  /** A close request. Sequenced, so it replays like data. */
  CLOSE: 0x30 as const,
  /** The end that follows a close sends nothing more. Sent the moment the CLOSE arrives, so a CLOSE after it from the
   *  same end asks for a shorter deadline. Sequenced, as CLOSE is. Payload: u32 lastSeq, the last seq its sender read on
   *  the channel. */
  CLOSE_ACK: 0x31 as const,
  /** Channel closed with an abort value (analogous to `throw Abort()`). Sequenced, as CLOSE is. */
  ABORT: 0x32 as const,
  /** Channel closed with an error, either way; a page's is `LOST`. Payload: u8 `WIRE_ERROR_CODE`. Sequenced, as CLOSE. */
  ERROR: 0x33 as const,
  /** Receiver → sender: bytes consumed plus window (mod 2^32), and the last seq it has, which the replay lets go. */
  WINDOW: 0x34 as const,
  /** Page → server: a broadcast's want. Payload: u32 its version, u8 bit 0 text, bit 1 binary. */
  WANT: 0x35 as const,
  /** Server → page: the broadcast's want at this version is in effect. Payload: u32 the version. */
  WANTED: 0x36 as const,
  /** BDP probe — receiver→sender. Sender echoes `BDP_PING_ACK` immediately so the
   *  receiver can measure bytes-in-flight during one RTT and grow `WINDOW` to BDP. Payload: u32, the probe's number. */
  BDP_PING: 0x37 as const,
  /** Payload: u32 the probe, u32 the least backlog at credit run-out (all ones: none), u32 path rtt in µs (0: none). */
  BDP_PING_ACK: 0x38 as const,
  /** Flow-control message-count limit. Parallel to `WINDOW` but counted in messages, not bytes,
   *  to bound receiver dispatch CPU regardless of message size. */
  MSG_WINDOW: 0x39 as const,
  /** "My side of the close is done": its acknowledged sends are answered and its `onClose()` cleanup settled. The end
   *  that decides the close sends its own only once it has the other's, so from it, it means the channel closed.
   *  Sequenced, as CLOSE is. Payload: u32 lastSeq, as CLOSE_ACK. */
  CLOSE_DONE: 0x3a as const,
  /** Server → client: an initial channel a RECONCILED left out, attached at `lastSeq` or not within
   *  `CHANNEL_CONNECT_TTL_MS`. */
  ATTACH_RESULT: 0x3b as const,
  /** Server → client: say at once, in a PIECES_ACK, what you took. No ix: wire-level, past its full range. */
  PIECES_ACK_REQ: 0x3c as const,
  /** Asks the receiver to say at once, in a RECEIPT, what it took: sent behind a lossy unit's last byte. No ix. */
  RECEIPT_REQ: 0x3d as const,
  /** What a receiver took, and when, on its own clock: the answer to a RECEIPT_REQ, which paces lossy sends. Payload:
   *  u32 took, u32 tookAtMs, u32 askAtMs, u32 sentAtMs. No ix. */
  RECEIPT: 0x3e as const,
}

/** Why a channel ended, as its ERROR frame or a refusal carries it. */
const WIRE_ERROR_CODE = {
  OVERFLOW: 0x01,
  LOST: 0x02,
  NOT_IN_EFFECT: 0x03,
  CLOSE_TIMED_OUT: 0x04,
  FRAME_OVER_LIMIT: 0x05,
  FRAME_REFUSED: 0x06,
  UNCONFIRMED: 0x07,
  UNREADABLE: 0x08,
  RECEIVE_BUDGET: 0x09,
  SEND_BUDGET: 0x0b,
  END_NOT_KEPT: 0x0a,
} as const

type WireErrorCode = (typeof WIRE_ERROR_CODE)[keyof typeof WIRE_ERROR_CODE]

/** The wire's control frames past the full wire-level range. */
function isPastRangeWireTag(tag: number): boolean {
  return tag === TAG.PIECES_ACK_REQ || tag === TAG.RECEIPT_REQ || tag === TAG.RECEIPT
}

function isWireCtrlTag(tag: number): boolean {
  return (tag > 0 && tag < DATA_TAG_MIN) || isPastRangeWireTag(tag)
}

function isChannelCtrlTag(tag: number): boolean {
  return tag >= CHANNEL_CTRL_TAG_MIN && !isPastRangeWireTag(tag)
}

/** `tag` may be read straight off a frame: an empty one has none, and isn't sequenced. */
function isSequencedTag(tag: number | undefined): boolean {
  return tag !== undefined && ((tag >= DATA_TAG_MIN && tag < CHANNEL_CTRL_TAG_MIN) || isClosingTag(tag))
}

/** A publish's body, which follows its head and names no channel. */
function isPublishBody(tag: number | undefined): boolean {
  return tag === TAG.PUBLISH || tag === TAG.PUBLISH_BINARY
}

/** Whether a frame of `tag` passes the data waiting ahead of it: not sequenced, nor FIN, which ends its wire's data. */
function passesData(tag: number): boolean {
  return !isSequencedTag(tag) && tag !== TAG.FIN
}

function isClosingTag(tag: number): boolean {
  return tag === TAG.CLOSE || tag === TAG.CLOSE_ACK || tag === TAG.CLOSE_DONE || tag === TAG.ABORT || tag === TAG.ERROR
}

/** The replay queue of a sequenced frame; `closing` holds the frame that ends a channel, which no byte budget drops. */
type ReplayKind = 'text' | 'binary' | 'closing'

function replayKindOf(tag: number): ReplayKind {
  if (isClosingTag(tag)) return 'closing'
  assert(tag >= DATA_TAG_MIN && tag < CHANNEL_CTRL_TAG_MIN)
  return carriesBytes(tag) ? 'binary' : 'text'
}

/** Whether a frame's payload is bytes its receiver hands on, which then outlive the message that brought them. */
function carriesBytes(tag: number | undefined): boolean {
  const { BINARY, BINARY_ACK_REQ, PUBLISH_BINARY, PUBLISH_BINARY_ACK_REQ } = TAG
  return tag === BINARY || tag === BINARY_ACK_REQ || tag === PUBLISH_BINARY || tag === PUBLISH_BINARY_ACK_REQ
}

/** Whether flow control counts a data frame (see `constants.ts`): a message, not an ack request or its answer. */
function countsCredit(tag: number): boolean {
  return tag === TAG.TEXT || tag === TAG.BINARY || tag === TAG.PUBLISH || tag === TAG.PUBLISH_BINARY
}
