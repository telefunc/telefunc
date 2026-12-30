export {
  TAG,
  COUNTS_FRONTIER,
  WIRE_ERROR_CODE,
  isWireCtrlTag,
  isChannelCtrlTag,
  isClosingTag,
  isSequencedTag,
  isPublishBody,
  replayKindOf,
  carriesBytes,
  countsCredit,
}
export type { ReplayKind, WireErrorCode }

import { assert } from '../../utils/assert.js'

// Tag layout — sparse ranges so range checks classify:
//   0x01–0x0f  wire-level control (no ix; seq 0 except on a LENGTH, a PIECE, a RECEIPT, a RECEIPT_REQ and a BARRIER)
//   0x10–0x2f  data plane (carries seq, payload varies)
//   0x30–      per-channel control (carries ix; seq 0 except on the closing frames)

const DATA_TAG_MIN = 0x10

const CHANNEL_CTRL_TAG_MIN = 0x30

const TAG = {
  // ─── Wire-level control (no ix) ───
  /** Client → server heartbeat. No payload. */
  PING: 0x01 as const,
  /** Server → client reply to each PING. No payload. */
  PONG: 0x02 as const,
  /** Server → page on the wire an upgrade moved the session off, its last frame: everything the server sent on it is
   *  ahead of it, and everything it sends on the new wire behind it. */
  FIN: 0x03 as const,
  /** Client → server on every (re)connect, and as channels open. JSON payload (`ReconcilePayload`). */
  RECONCILE: 0x04 as const,
  /** Server → client after reconcile. JSON payload (`ReconciledPayload`). */
  RECONCILED: 0x05 as const,
  /** Server → client wire-probe ack. Sent over the SSE downstream after the long-lived
   *  client→server stream-request POST's metadata has been parsed: what the page writes on that POST from then on
   *  reaches the server as it is sent. Until it comes, the page sends in batch POSTs. */
  STREAM_REQUEST_OPEN_ACK: 0x06 as const,
  /** Page → server on a probe WebSocket, its first frame: stage it to take over a session. JSON payload
   *  (`PreparePayload`). */
  PREPARE: 0x07 as const,
  /** Server → page on a probe: staged, with the bytes the page may send on it before the commit (`ReadyPayload`). Then,
   *  bare, as the commit moved the session onto the probe: the page sends on it as on any wire. */
  READY: 0x08 as const,
  /** Page → server on the wire it moves the session off, its last frame: the session moves to the probe of its seq's
   *  attempt, as everything the page sent on the old wire went ahead of it. */
  BARRIER: 0x09 as const,
  /** A piece of a frame too large for one write turn (`fragments.ts`). Its index and seq: the route of a routed frame,
   *  else 0. Payload: u32 the frame's kind and bytes, then at least one byte of it. */
  PIECE: 0x0a as const,
  /** What this side read of the wire, its timing and its channels' grants
   *  (`flowControl/Ingress.ts`). Its seq: the bytes read (mod 2^32). Payload: u8 flags, a
   *  timing echo if flag bit 0, a rate span if bit 1, if bit 2 u16 n and the n u16 indexes of
   *  the channels its sender let go, then grant rows. */
  RECEIPT: 0x0b as const,
  /** A mark: say in a RECEIPT when this arrived. Its seq: the mark, never 0. Its index: 1 where
   *  it rides, with u32 the sender's ms as it went for payload, else 0. Payload: none, or u32
   *  the sender's base round trip plus how late receipts came back lately, in µs (0 where
   *  unmeasured), and a row per channel its peer's credit holds back. */
  RECEIPT_REQ: 0x0c as const,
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
  /** Page → server: a broadcast's want. Payload: u32 its version, u8 bit 0 text, bit 1 binary, then an add-on's
   *  `parts` as JSON, where it has any. */
  WANT: 0x35 as const,
  /** Server → page: the broadcast's want at this version is in effect. Payload: u32 the version. */
  WANTED: 0x36 as const,
  /** "My side of the close is done": its acknowledged sends are answered and its `onClose()` cleanup settled. The end
   *  that decides the close sends its own only once it has the other's, so from it, it means the channel closed.
   *  Sequenced, as CLOSE is. Payload: u32 lastSeq, as CLOSE_ACK. */
  CLOSE_DONE: 0x3a as const,
  /** Server → client: an initial channel a RECONCILED left out, attached at `lastSeq` or not within
   *  `CHANNEL_CONNECT_TTL_MS`. */
  ATTACH_RESULT: 0x3b as const,
}

/** Per tag, whether its frames count toward the bytes a receipt says were read
 *  (`carrierBytes.ts`); a tag not listed counts. Feedback on what arrived doesn't, as it would
 *  otherwise count itself forever, nor does the heartbeat: it takes its time on the wire, but
 *  nothing waits for a receipt of it. */
const COUNTS_FRONTIER: { readonly [tag: number]: boolean } = {
  [TAG.PING]: false,
  [TAG.PONG]: false,
  [TAG.RECEIPT]: false,
  [TAG.RECEIPT_REQ]: false,
}

/** Why a channel ended, as its ERROR frame or a refusal carries it. */
const WIRE_ERROR_CODE = {
  OVERFLOW: 0x01,
  LOST: 0x02,
  NOT_IN_EFFECT: 0x03,
  ENDED: 0x0c,
  CLOSE_TIMED_OUT: 0x04,
  FRAME_OVER_LIMIT: 0x05,
  FRAME_REFUSED: 0x06,
  UNCONFIRMED: 0x07,
  UNREADABLE: 0x08,
  RECEIVE_BUDGET: 0x09,
  END_NOT_KEPT: 0x0a,
  GAPPED: 0x0b,
} as const

type WireErrorCode = (typeof WIRE_ERROR_CODE)[keyof typeof WIRE_ERROR_CODE]

function isWireCtrlTag(tag: number): boolean {
  return tag > 0 && tag < DATA_TAG_MIN
}

function isChannelCtrlTag(tag: number): boolean {
  return tag >= CHANNEL_CTRL_TAG_MIN
}

/** `tag` may be read straight off a frame: an empty one has none, and isn't sequenced. */
function isSequencedTag(tag: number | undefined): boolean {
  return tag !== undefined && ((tag >= DATA_TAG_MIN && tag < CHANNEL_CTRL_TAG_MIN) || isClosingTag(tag))
}

/** A publish's body, which follows its head and names no channel. */
function isPublishBody(tag: number | undefined): boolean {
  return tag === TAG.PUBLISH || tag === TAG.PUBLISH_BINARY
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
