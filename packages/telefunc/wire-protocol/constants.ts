import { assert, assertUsage } from '../utils/assert.js'
import { isObject } from '../utils/isObject.js'

export const SERIALIZER_PREFIX_FILE = '!TelefuncFile:'
export const SERIALIZER_PREFIX_BLOB = '!TelefuncBlob:'
export const SERIALIZER_PREFIX_FILE_DOWNLOAD = '!TelefuncFileDownload:'
export const SERIALIZER_PREFIX_BLOB_DOWNLOAD = '!TelefuncBlobDownload:'
export const SERIALIZER_PREFIX_STREAM = '!TelefuncStream:'
export const SERIALIZER_PREFIX_GENERATOR = '!TelefuncGenerator:'
export const SERIALIZER_PREFIX_PROMISE = '!TelefuncPromise:'
export const SERIALIZER_PREFIX_CHANNEL = '!TelefuncChannel:'
export const SERIALIZER_PREFIX_FUNCTION = '!TelefuncFunction:'
export const SERIALIZER_PREFIX_BROADCAST = '!TelefuncBroadcast:'

/** Marker key used on the ack payload of a server-returned function when its arg shield
 *  rejects the incoming args. The client-side reviver detects this and throws on the
 *  caller's side — keeps the channel oblivious to shield semantics. */
export const FN_SHIELD_ERROR_KEY = '__telefunc_fn_shield_error'

// ===== Streaming error frames =====

/** Marker u32 value used as frame length in streaming responses to signal an error frame. */
export const STREAMING_ERROR_FRAME_MARKER = 0xffffffff

// ===== Transport =====

export const STREAM_TRANSPORT = {
  BINARY_INLINE: 'binary-inline',
  CHANNEL: 'channel',
  SSE_INLINE: 'sse-inline',
} as const

export const CHANNEL_TRANSPORT = {
  SSE: 'sse',
  WS: 'ws',
} as const

/** Transport for streamed values returned by telefunctions. */
export type StreamTransport = (typeof STREAM_TRANSPORT)[keyof typeof STREAM_TRANSPORT]

const STREAM_TRANSPORTS: readonly unknown[] = Object.values(STREAM_TRANSPORT)
/** Whether `value` names a stream transport. */
export function isStreamTransport(value: unknown): value is StreamTransport {
  return STREAM_TRANSPORTS.includes(value)
}

/** `config.stream` as the user set it, validated. */
export function parseStreamConfig(val: unknown): { transport?: StreamTransport } {
  assertUsage(isObject(val), 'config.stream should be an object')
  const next: { transport?: StreamTransport } = {}
  for (const [key, value] of Object.entries(val)) {
    assertUsage(key === 'transport', `Unknown config.stream.${key}`)
    assertUsage(
      isStreamTransport(value),
      "`config.stream.transport` should be 'binary-inline', 'sse-inline', or 'channel'",
    )
    next.transport = value
  }
  return next
}
export const DEFAULT_STREAM_TRANSPORT: StreamTransport = STREAM_TRANSPORT.BINARY_INLINE

/** Transport for persistent channels created with `new Channel()`. */
export type ChannelTransport = (typeof CHANNEL_TRANSPORT)[keyof typeof CHANNEL_TRANSPORT]
/** Ordered list of transports to use for channels. `['sse', 'ws']` starts on SSE and upgrades to WebSocket. */
export type ChannelTransports = ChannelTransport[]

/** `configPath`'s value as the transports it lists, validated; `example` is what its message suggests. */
export function validateChannelTransports(val: unknown, configPath: string, example: string): ChannelTransports {
  assertUsage(
    Array.isArray(val) && val.length > 0 && val.every((v) => v === 'sse' || v === 'ws'),
    `\`${configPath}\` should be an array of transports, e.g. ${example}`,
  )
  return val as ChannelTransports
}

/** Default transports the client tries, in order. Starts on SSE and upgrades to WS if available. */
export const DEFAULT_CLIENT_CHANNEL_TRANSPORTS: ChannelTransports = [CHANNEL_TRANSPORT.SSE, CHANNEL_TRANSPORT.WS]
/** Default transports the server allows. A page is offered `'ws'` only where its server takes upgrades. */
export const DEFAULT_SERVER_CHANNEL_TRANSPORTS: ChannelTransports = [CHANNEL_TRANSPORT.SSE, CHANNEL_TRANSPORT.WS]

/** The close code of a WebSocket its page closes for good, sent with the leave request, which Firefox drops as a tab
 *  closes. Not 1000 or 1001: a proxy that restarts closes its sockets with 1001, as a browser does for a page that
 *  unloads, and the page will come back. */
export const WS_CLOSE_PAGE_LEFT = 4000

/** The version of the channel wire, which each channel request names in its URL. A server on another version refuses
 *  the page's channels with `WS_CLOSE_WIRE_VERSION` or `STATUS_CODE_WIRE_VERSION`, which the page reports as a page to
 *  reload: those two never change. */
export const WIRE_VERSION = 9
export const WS_CLOSE_WIRE_VERSION = 4001
export const STATUS_CODE_WIRE_VERSION = 409

/** The close code of a WebSocket the server ended with a refusal, which its reason carries (`refusal.ts`'s `wireEnd`):
 *  the channel it names ends with its cause, or every channel of the page's session where it names none. */
export const WS_CLOSE_REFUSED = 4002

/** A response header naming where the page's session lives (Cloudflare: its Durable Object's region). The page then
 *  names it in its session URL, so its requests reach that session from wherever they come. */
export const SESSION_HOME_HEADER = 'x-telefunc-home'

// ===== SSE -> WS upgrade =====

/** The least and most an upgrade's step waits (`Upgrade`'s patience): a step of `n` round trips waits three times as
 *  many, the loss margin of RFC 9000 §8.2.4, within these. */
export const UPGRADE_PATIENCE_MIN_MS = 3_000
export const UPGRADE_PATIENCE_MAX_MS = 30_000

/** The longest wait before an upgrade is tried again after a failed one: each failure in a row doubles it. */
export const UPGRADE_RETRY_MAX_MS = 300_000

/** How long a staged, uncommitted upgrade may hold its session before the probe is dropped: twice the longest step the
 *  page waits. A batch POST out longer than that holds the BARRIER back past it: the page then reconnects. */
export const UPGRADE_STAGE_TTL_MS = 2 * UPGRADE_PATIENCE_MAX_MS

/** The most upgrades staged at once, one per session: each holds a probe WebSocket no session vouches for yet. */
export const UPGRADE_MAX_STAGES = 1_024

/** What a probe may send before its upgrade commits, reserved for it as it stages, and what every stage reserves at
 *  once. A stage past the pool is granted what is left of it, down to nothing, rather than refused (what caps the stages
 *  is their count, `UPGRADE_MAX_STAGES`): its page then waits for the commit to send. */
export const UPGRADE_EARLY_BYTES = 256 * 1024
export const UPGRADE_EARLY_POOL_BYTES = 64 * 1024 * 1024

// ===== Server ingress bounds =====

/** Longest channel id, in bytes (`isChannelId`, wire/payloads.ts). */
export const MAX_CHANNEL_ID_BYTES = 256

/** Largest data-plane frame. Generous because it carries user payloads. */
export const WIRE_MAX_RAW_FRAME_BYTES = 64 * 1024 * 1024

/** The single channels-per-connection limit: the client refuses to open past it, a RECONCILE or barrier may
 *  list no more, and the control-frame byte cap is derived from it (`WIRE_MAX_CTRL_FRAME_BYTES`, wire/payloads.ts). (The wire could address
 *  65 536 — a u16 index — but that is exhaustion, not a working limit.) */
export const MAX_CHANNELS_PER_CONNECTION = 4_096

/** A peer past its wire's allowance of unprocessed frames is terminated: this base, plus a window per channel. */
export const WIRE_RECV_BACKLOG_BASE_BYTES = WIRE_MAX_RAW_FRAME_BYTES

/** Largest SSE request metadata header the server will read off a POST body. */
export const SSE_METADATA_MAX_BYTES = 64 * 1024

/** How long a RECONCILE waits for RECONCILED, and the wire for any frame where tracked, before the page reconnects. */
export const RECONCILE_TIMEOUT_MS = 10_000

/** The slowest link a page's reconnect is kept working on, Slow 3G's 400 kbit/s, in bytes per ms. */
export const RECONCILE_FLOOR_BYTES_PER_MS = 50

// ===== Multiplexed SSE transport =====

/** Shorter flush delay for the first SSE batch POST after an idle period. */
export const SSE_POST_IDLE_FLUSH_DELAY_MS = 50

/** Idle window used to decide whether the next upstream SSE batch is post-idle. */
export const SSE_FLUSH_THROTTLE_MS = 300

/** A POST out past this plus its bytes at `SSE_POST_MIN_BYTES_PER_S` is lost; generous, as a proxy may hold bodies. */
export const SSE_POST_FLOOR_MS = 30_000
export const SSE_POST_MIN_BYTES_PER_S = 16 * 1024

/** A batch POST is sized to take about this long, so what waits behind it, a window refresh or a RECONCILE, waits as long. */
export const SSE_POST_TARGET_MS = 1500
/** The smallest a batch POST's allowance gets, however slow the uplink. */
export const SSE_POST_MIN_BYTES = 64 * 1024

/** Latest-send deadline for SSE reconcile batches so immediate channel activity can coalesce into one POST. */
export const SSE_RECONCILE_DEADLINE_MS = 10

// ===== Channel transport defaults =====

export const CHANNEL_RECONNECT_TIMEOUT_MS = 60_000
export const CHANNEL_IDLE_TIMEOUT_MS = 60_000
export const CHANNEL_PING_INTERVAL_MS = 5_000
export const CHANNEL_PING_INTERVAL_MIN_MS = 1_000
export const CHANNEL_CLOSE_TIMEOUT_MS = 5_000
/** The longest delay a timer takes: past it, setTimeout fires at once. Bounds every duration a channel waits out. */
export const TIMER_DELAY_MAX_MS = 2 ** 31 - 1

// ===== Frames in pieces, and the path (see `wire/fragments.ts`, `flowControl/PathEstimate.ts`) =====

/** The most bytes of the small frames one task sends that go in one WebSocket message: a frame this size or larger
 *  goes alone. On a page's upload, the bytes at which a pass stops writing records into its chunk, the record that
 *  reaches them the last. */
export const WIRE_GATHER_BYTES = 16 * 1024
/** The most a PIECE carries: what crosses well inside a WebSocket's 10 s ping deadline at `RECONCILE_FLOOR_BYTES_PER_MS`
 *  (5.24 s at 400 kbit/s), so that a large frame on the slowest link a wire is kept on still delivers before the
 *  deadline takes the wire for dead. */
export const WIRE_PIECE_MAX_BYTES = 256 * 1024
/** The least a PIECE carries but for a frame's last: a smaller one costs more in headers and turns than its wait. */
export const WIRE_PIECE_MIN_BYTES = 1024
/** What a turn hands one lane at most on a measured path: this many ms of its rate, so another lane's frame waits no
 *  longer behind it. */
export const WIRE_TURN_MS = 20
/** A sender marks its data for a prompt receipt once half its send-ahead went unmarked, and this much at least... */
export const WIRE_MARK_MIN_BYTES = 16 * 1024
/** ...at most this often, but for the second mark of a busy run before a rate is measured. */
export const WIRE_MARK_GAP_MS = 50
/** How soon a sender looks again while its data waits for copy room another wire frees. */
export const WIRE_COPY_RETRY_MS = 50
/** The least data a sender with a measured path keeps in flight. */
export const WIRE_SEND_AHEAD_MIN_BYTES = 64 * 1024
/** A sender keeps in flight what the path drains in this many base round trips, or in two `WIRE_TURN_MS` turns where
 *  that is more, and at least `WIRE_SEND_AHEAD_MIN_BYTES`: reliable data needs no room for newer values to replace it. */
export const WIRE_SEND_AHEAD_ROUND_TRIPS = 4
/** What a lossy sender allows past its wire's own wait and its least round trip: their variation, a confirmation's wait. */
export const LOSSY_CONFIRM_SLACK_MS = 300
/** How long a path's least round trip stands: one that slowed, or a queue that formed before it was timed, shows within
 *  it. */
export const LOSSY_RTT_WINDOW_MS = 10_000
/** The most a broadcast's or a Room's `messages()` loop holds behind, and a participant holds before its first
 *  `listen()`: publishes don't wait for their listeners. */
export const PUBLISH_HOLD_BYTES = 2 * 1024 * 1024
/** The most one server channel holds for its page, however large `config.channel.maxMemory`: a sender that awaits each
 *  send holds one, so only sends nobody awaits reach it. */
export const CHANNEL_HOLD_MAX_BYTES = 320 * 1024 * 1024

// Client-side channel reconnect defaults
export const CHANNEL_RECONNECT_INITIAL_DELAY_MS = 500
export const CHANNEL_RECONNECT_MAX_DELAY_MS = 5_000

/** How long a channel waits for its peer to connect: it outlasts a page's noticing its wire died, and a reconnect. */
export const CHANNEL_CONNECT_TTL_MS = RECONCILE_TIMEOUT_MS + CHANNEL_RECONNECT_MAX_DELAY_MS

// ===== Credit-based flow control =====
//
// Peak throughput across a credit-based wire is `W / RTT` — once a sender exhausts `W`
// it must wait one round-trip for the receiver's credit refresh. Sizing `W` to the
// link's BDP is the only way to avoid this stall (no algorithm beats W/RTT). Rather
// than picking a single fixed `W`, a sender whose credit ran out says so in its next
// RECEIPT_REQ, with its path's round, and the receiver sizes `W` to what it consumes in
// three of the sender's rounds: that round, plus how long a grant that rides waits for its
// request (see `ReceiveCredit.grow`). Idle channels stay at the small
// initial cost; fat-pipe channels reach the cap in a few asks.
//
// Scope — which frames credit governs:
//
//   TEXT, BINARY (no-ack)     credit-counted on send and on receive
//   *_ACK_REQ variants        NOT credit-counted — kept out of scope to avoid
//                             overloading `await send({ack:true})`. If credit gated
//                             the ack Promise too, the caller's await would block on
//                             ack arrival AND credit refresh, which is confusing for
//                             users. `await` is already the natural backpressure
//                             signal here. Revisit if real workloads need it.
//                             Also NOT tracked via `ReceiveCredit.onConsumed` on
//                             receive — those bytes were never in the sender's
//                             credit budget, so counting them would advertise
//                             free buffer the receiver doesn't actually have.
//   ACK_RES                   bypasses credit on send to prevent request/response
//                             deadlocks (server with depleted credit could otherwise
//                             never reply to a client that's waiting for that reply
//                             to free credit).
//   PUBLISH, PUBLISH_BINARY   a BroadcastChannel's or an extension's fan-out: nothing waits
//                             on them, so the server counts no credit for them. The page
//                             counts them in bytes only, taking no message credit, against
//                             the largest byte window from the start.
//
// Window semantics: a RECEIPT's grant row advertises cumulative limits, as QUIC's MAX_DATA does.
//
// Replay: each end keeps what it sent on a channel until a grant row acknowledges it, to replay after a reconnect.

/** Initial credit window — sized so a typical ~MB-scale burst doesn't stall on
 *  the ramp-up. Grows on its sender's demand up to `CREDIT_WINDOW_MAX_BYTES`. */
export const CREDIT_WINDOW_INITIAL_BYTES = 2 * 1024 * 1024

/** Hard cap on the adaptive credit window — bounds per-channel buffering worst case.
 *  Covers ~5 Gbit/s × 100 ms RTT or ~500 Mbit/s × 1 s RTT. */
export const CREDIT_WINDOW_MAX_BYTES = 64 * 1024 * 1024

/** The most a batch POST is sized to carry (see `SSE_POST_TARGET_MS`). */
export const SSE_POST_MAX_BYTES = CREDIT_WINDOW_MAX_BYTES / 2

/** Each queue of a page's replay buffer: past what it may have in flight, as a frame enters only as it leaves. */
export const CHANNEL_CLIENT_REPLAY_BUFFER_BYTES = 2 * CREDIT_WINDOW_MAX_BYTES

/** Initial per-channel message-count credit. Independent of the byte budget:
 *  many tiny frames within a normal byte window can still bury the receive loop
 *  in dispatch work. Grows on the sender's demand as the byte window does, each
 *  axis saturating its own window independently. */
export const CREDIT_MSG_WINDOW_INITIAL = 100

/** Hard cap on the adaptive message-count window. The self-utilisation gate in
 *  `ReceiveCredit.onDemand` stops growth long before this on hosts that can't
 *  sustain the dispatch rate. */
export const CREDIT_MSG_WINDOW_MAX = 50_000
/** See `WIRE_RECV_BACKLOG_BASE_BYTES`: a peer may have a whole window's frames unprocessed on top. */
export const WIRE_RECV_BACKLOG_BASE_FRAMES = CREDIT_MSG_WINDOW_MAX

/** Rolling window over which `SelfTime` measures telefunc's own contribution to the
 *  event loop (telefunc-side self-time vs wall-clock). 1 s captures recent
 *  pressure without lingering on stale history. */
export const FC_SELF_TIME_WINDOW_MS = 1000

/** How much a page's channel sends between macrotask yields, so its browser keeps the wire fed (see `SendCredit`). */
export const FC_PAGE_YIELD_BYTES = 64 * 1024

/** Self-utilisation threshold above which the flow-control sender yields a
 *  macrotask before its next send, and above which the receiver
 *  refuses to grow either window. Half the loop reserved for everything else
 *  (UI, other channels, GC). Higher = throughput-first; lower = realtime-first.
 *
 *  Note: this measures *our* CPU share specifically. An unrelated UI library
 *  hogging the loop doesn't affect this value, so we don't falsely throttle
 *  telefunc when the choke is elsewhere. */
export const FC_SELF_UTIL_THRESHOLD = 0.5

// ===== Cloudflare streaming upload chain =====

/** Start the next POST at 56 MiB, leaving 36 MiB for messages during the handoff. */
export const UPLOAD_ROTATE_BYTES = 56 * 1024 * 1024
/** 92 MiB (56 + 36) stays below Cloudflare Workers' 100 MB request body limit on Free and Pro. */
export const UPLOAD_MAX_BODY_BYTES = 92 * 1024 * 1024
/** Hold up to 36 MiB during handoff, enough for a 32 MiB Durable Object WebSocket message plus framing and smaller messages. */
export const UPLOAD_HANDOFF_MAX_BYTES = 36 * 1024 * 1024
/** Let four retiring POSTs await their receipts so rotation can keep sending while responses catch up. */
export const MAX_RETIRING_UPLOADS = 4
/** Give a departing page's WebSocket close up to 2 seconds to arrive after its upload fails. */
export const UPLOAD_LOSS_CLOSE_GRACE_MS = 2_000
/** Start the next POST after 40,000 messages. A POST is one Durable Object invocation, whose CPU time (30 seconds by
 *  default, https://developers.cloudflare.com/durable-objects/platform/limits/) every message it carries shares: small
 *  messages can use it up before they fill the byte budget. */
export const UPLOAD_ROTATE_MESSAGES = 40_000
/** Cap each POST at 50,000 messages, allowing 10,000 more while the next POST opens. */
export const UPLOAD_MAX_MESSAGES = 50_000

assert(UPLOAD_ROTATE_BYTES + UPLOAD_HANDOFF_MAX_BYTES <= UPLOAD_MAX_BODY_BYTES)
assert(UPLOAD_ROTATE_MESSAGES <= UPLOAD_MAX_MESSAGES)
