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

/** What a held send takes beyond its payload, its callbacks and promise, rounded up: one buffered, waiting as a lossy
 *  channel's newest, awaiting its answer or credit, kept to replay, or waiting in the in-memory broadcast adapter. A
 *  lossy send kept to replay is a publish, and holds what one does. */
export const HELD_SEND_OVERHEAD_BYTES = 512

// ===== Channel pump frame tags =====

/** 1-byte tag prefixed to every binary send in per-channel streaming pumps. */
export const CHANNEL_PUMP_TAG_DATA = 0x00
export const CHANNEL_PUMP_TAG_ERROR = 0x01
/** The producer's end, before its close: a stream whose channel closes without it was cut short. */
export const CHANNEL_PUMP_TAG_END = 0x02
/** A chunk's part that more of it follows: the reader joins the parts up to the chunk's last, its `TAG_DATA`. */
export const CHANNEL_PUMP_TAG_PART = 0x03

// ===== Streaming error frames =====

/** Marker u32 value used as frame length in streaming responses to signal an error frame. */
export const STREAMING_ERROR_FRAME_MARKER = 0xffffffff

/** Error types used in streaming error frame payloads. */
export const STREAMING_ERROR_TYPE = {
  ABORT: 'abort',
  BUG: 'bug',
} as const
export type StreamingErrorType = (typeof STREAMING_ERROR_TYPE)[keyof typeof STREAMING_ERROR_TYPE]

/** Streaming error frame payload: abort with value. */
export type StreamingErrorFrameAbort = {
  type: typeof STREAMING_ERROR_TYPE.ABORT
  abortValue: unknown
}

/** Streaming error frame payload: unhandled bug (no details sent to client). */
export type StreamingErrorFrameBug = {
  type: typeof STREAMING_ERROR_TYPE.BUG
}

/** Union of all streaming error frame payloads. */
export type StreamingErrorFramePayload = StreamingErrorFrameAbort | StreamingErrorFrameBug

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

/** An attempt not open within 3 × the last open R is cut: TCP's first timeout from R (RFC 6298 §2.2)… */
export const ATTEMPT_ALLOWANCE_OPENS = 3
/** …and never sooner than 3 s, with no open measured too: a TLS open over Slow 3G takes 1.3 s. */
export const ATTEMPT_ALLOWANCE_MIN_MS = 3_000
/** Each attempt cut since the last open is given this many times as long as the one before it. */
export const ATTEMPT_ALLOWANCE_GROWTH = 2

/** How long to wait for the probe WebSocket to open. */
export const WS_PROBE_TIMEOUT_MS = 3_000

/** The close code of a WebSocket its page closes for good. Not 1000 or 1001: a proxy that restarts closes its sockets
 *  with 1001, as a browser does for a page that unloads, and the page will come back. */
export const WS_CLOSE_PAGE_LEFT = 4000

/** The version of the channel wire, which each channel request names in its URL. A server on another version refuses
 *  the page's channels with `WS_CLOSE_WIRE_VERSION` or `STATUS_CODE_WIRE_VERSION`, which the page reports as a page to
 *  reload: those two never change. */
export const WIRE_VERSION = 5
export const WS_CLOSE_WIRE_VERSION = 4001
export const STATUS_CODE_WIRE_VERSION = 409

/** The close code of a WebSocket the server ended with a refusal, which its reason carries (`refusal.ts`'s `wireEnd`):
 *  the channel it names ends with its cause, or every channel of the page's session where it names none. */
export const WS_CLOSE_REFUSED = 4002

/** A response header naming where the page's session lives (Cloudflare: its Durable Object's region). The page then
 *  names it in its session URL, so its requests reach that session from wherever they come. */
export const SESSION_HOME_HEADER = 'x-telefunc-home'

// ===== SSE -> WS upgrade =====

/** Batch mode: the barrier's wait for the POST out; one still out then is an upload, and the upgrade waits for the drain. */
export const UPGRADE_DRAIN_TIMEOUT_MS = 2_000

/** Post-flip wait: FIN on the old wire from the flip or its last delivery if later, RECONCILED on the new one. */
export const UPGRADE_HANDOFF_JOIN_TIMEOUT_MS = 2_000

/** Past either bound the upgrade is abandoned rather than letting a stalled join buffer forever. */
export const UPGRADE_HANDOFF_BUFFER_BYTES = 8 * 1024 * 1024
export const UPGRADE_HANDOFF_BUFFER_FRAMES = 4_096

/** Wall-clock bound on one attempt, PREPARE to flip (see the assertion below). */
export const UPGRADE_ATTEMPT_TIMEOUT_MS = 10_000

/** How long a staged, uncommitted upgrade may hold its session before the probe is dropped. */
export const UPGRADE_STAGE_TTL_MS = 10_000

/** Longest channel id the wire will carry, as JSON writes it (`isChannelId`, wire/payloads.ts). */
export const UPGRADE_MAX_ID_BYTES = 256

/** Bounds what unauthenticated PREPARE frames can pin in memory before any of them commits. */
export const UPGRADE_MAX_STAGED_RECORDS = 1_024
export const UPGRADE_MAX_STAGED_BYTES = 64 * 1024 * 1024

// ===== Server ingress bounds =====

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
/** Largest metadata of a binary call the server will read: the most a V8 server can decode into one string, which holds
 *  at most 536,870,888 UTF-16 code units, each at most 3 bytes of UTF-8. A V8 client (Chrome, Node, Deno) can't encode
 *  more either; a JSC one (Safari, Bun), whose strings hold 2,147,483,647, can, but no real call carries that much
 *  metadata: its files go in the body's binary frames. */
export const CALL_METADATA_MAX_BYTES = 536_870_888 * 3
/** An event is encoded and goes to its stream a slice of its frame at a time, so nothing holds it whole. A multiple of 3,
 *  as base64 of such a slice joins the next one's. */
export const SSE_EVENT_SLICE_BYTES = 48 * 1024

/** How long a RECONCILE waits for RECONCILED, and the wire for any frame where tracked, before the page reconnects. */
export const RECONCILE_TIMEOUT_MS = 10_000

/** The slowest link a page's reconnect is kept working on, Slow 3G's 400 kbit/s, in bytes per ms. */
export const RECONCILE_FLOOR_BYTES_PER_MS = 50

// An attempt outliving the reconcile watchdog would let the watchdog drop the wire mid-commit.
assert(UPGRADE_ATTEMPT_TIMEOUT_MS <= RECONCILE_TIMEOUT_MS)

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
/** Past the first retry, `CHANNEL_RECONNECT_INITIAL_DELAY_MS`, and a handshake. */
export const CHANNEL_RECONNECT_TIMEOUT_MIN_MS = 1_000
export const CHANNEL_IDLE_TIMEOUT_MS = 60_000
export const CHANNEL_PING_INTERVAL_MS = 5_000
export const CHANNEL_PING_INTERVAL_MIN_MS = 1_000
export const CHANNEL_CLOSE_TIMEOUT_MS = 5_000
/** The longest delay a timer takes: past it, setTimeout fires at once. Bounds every duration a channel waits out. */
export const TIMER_DELAY_MAX_MS = 2 ** 31 - 1

// ===== WebSocket frames in pieces (see `pieces.ts`) =====

/** A receiver acknowledges a frame over this size, or, where its peer holds data back, this many bytes of any frames. */
export const WIRE_PIECES_ACK_BYTES = 16 * 1024
/** The second of a frame's first two pieces with no rate measured: their arrivals' gap measures the rate. */
export const WIRE_PROBE_PAIR_BYTES = 2 * 1024
/** The most a WebSocket's first announced message carries: what a ping deadline carries on any link a PING crosses. */
export const WIRE_PROBE_FIRST_BYTES = 64
/** The least time a probe's measure takes: the coarsest clock a browser gives a page. */
export const WIRE_PROBE_CLOCK_MS = 1
/** A frame goes whole only if it would cross within a ping interval at the fastest measured rate divided by this. */
export const WIRE_PIECE_RATE_MARGIN = 8
/** The most bytes of the small frames one task sends that go in one message, which holds at most one data frame on a
 *  page. A frame this size or larger goes alone. */
export const WIRE_GATHER_BYTES = 16 * 1024
/** An announced message may carry twice the one before it, or this many bytes whatever that carried. */
export const WIRE_ANNOUNCED_MIN_BYTES = 8 * 1024
/** A receiver waits this many times as long for the next announced message as it takes at the last one's rate. */
export const WIRE_ANNOUNCED_WAIT_MARGIN = 2
/** How long a measured rate stands after it last rose: past it, the next measure replaces it, lower or not. */
export const WIRE_PIECE_RATE_WINDOW_MS = 60_000
/** A receiver sends at most one PIECES_ACK this often, covering every frame it took since the last. */
export const WIRE_PIECES_ACK_GAP_MS = 50
/** A page acknowledges what it took once this much waits for a frame to say it: the server keeps each wire's copies
 *  `WIRE_SEND_AHEAD_MIN_BYTES` ahead of what the page said, and room for a piece past what arrives meanwhile. */
export const WIRE_UNREPORTED_MAX_BYTES = 32 * 1024
/** The same where its peer holds data back by what it acknowledges (see `flowControl/client/ClientHeadroom.ts`). */
export const WIRE_SEND_ACK_GAP_MS = 10
/** Where its peer holds data back, a receiver acks data this soon once `WIRE_SEND_ACK_MIN_BYTES` wait, not 16 KiB. */
export const WIRE_SEND_ACK_MS = 25
/** What such an acknowledgement covers at least: its own bytes stay under 1% of it. */
export const WIRE_SEND_ACK_MIN_BYTES = 2 * 1024
/** The least data the sender on a WebSocket, page or server, hands its socket ahead of its peer's acknowledgements. */
export const WIRE_SEND_AHEAD_MIN_BYTES = 64 * 1024
/** A server hands its socket data while its path holds less than the page takes in this many least round trips, and
 *  at least `WIRE_SEND_AHEAD_MIN_BYTES` (`ServerHeadroom.window()`). */
export const WIRE_SEND_AHEAD_ROUND_TRIPS = 4
/** How many milliseconds of its uplink's measured rate a page hands its socket ahead of acknowledgements (the allowance
 *  in `ClientHeadroom`). It caps only that part: a page hands at least `WIRE_SEND_AHEAD_MIN_BYTES`, so on a link that
 *  drains less than that in 300 ms, a frame waits in the socket longer. A lossy send's confirmation is late past this,
 *  its slack and a round trip (`behindAfter()` in `WireSender` for a WebSocket page, and in `WsTransport`). */
export const WIRE_QUEUE_DELAY_MS = 300
/** What a lossy sender allows past its wire's own wait and its least round trip: their variation, a confirmation's wait. */
export const LOSSY_CONFIRM_SLACK_MS = 300
/** The most a broadcast's or a Room's `messages()` loop holds behind, and a participant holds before its first
 *  `listen()`: publishes don't wait for their listeners. */
export const PUBLISH_HOLD_BYTES = 2 * 1024 * 1024
/** The most one server channel holds for its page, however large `config.channel.maxMemory`: a sender that awaits each
 *  send holds one, so only sends nobody awaits reach it. */
export const CHANNEL_HOLD_MAX_BYTES = 320 * 1024 * 1024
/** A stream's chunk larger than this goes in parts, each a message under every channel's frame limit (32 MiB on
 *  Cloudflare) and under the smallest `maxMemory`; its reader gets the chunk whole. */
export const STREAM_CHUNK_PART_BYTES = 1024 * 1024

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
// than picking a single fixed `W`, the receiver maintains a gRPC-style BDP estimator
// (see `flowControl/BdpEstimator.ts`) that probes the in-flight byte count once per RTT and
// doubles `W` whenever the sample saturates ≥ 2/3 of the current window, unless a queue
// the probe's ack waited behind accounts for it. Idle channels stay at the small initial
// cost; fat-pipe channels climb to the cap within a handful of RTTs.
//
// Scope — which frames credit governs:
//
//   TEXT, BINARY (no-ack)     credit-counted on send, BDP-tracked on receive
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
//                             counts them in bytes only, taking no message credit and
//                             starting no BDP probe, against the largest byte window from
//                             the start.
//
// Window semantics: `WINDOW` and `MSG_WINDOW` advertise cumulative limits, as QUIC's MAX_DATA does.
//
// Replay: each end keeps what it sent on a channel until a `WINDOW` acknowledges it, to replay after a reconnect.

/** Initial credit window — sized so a typical ~MB-scale burst doesn't stall on
 *  the BDP ramp-up. Grows further via the estimator up to `CREDIT_WINDOW_MAX_BYTES`. */
export const CREDIT_WINDOW_INITIAL_BYTES = 2 * 1024 * 1024

/** Initial window when SSE upstream has fallen back to per-frame POSTs — each
 *  POST has its own RTT, so a small window would spend it on flow-control alone. */
export const CREDIT_WINDOW_INITIAL_BYTES_BATCH = 8 * 1024 * 1024

/** Hard cap on the adaptive credit window — bounds per-channel buffering worst case.
 *  Covers ~5 Gbit/s × 100 ms RTT or ~500 Mbit/s × 1 s RTT. */
export const CREDIT_WINDOW_MAX_BYTES = 64 * 1024 * 1024

/** The most a batch POST is sized to carry (see `SSE_POST_TARGET_MS`). */
export const SSE_POST_MAX_BYTES = CREDIT_WINDOW_MAX_BYTES / 2

/** Each queue of a page's replay buffer: past what it may have in flight, as a frame enters only as it leaves. */
export const CHANNEL_CLIENT_REPLAY_BUFFER_BYTES = 2 * CREDIT_WINDOW_MAX_BYTES

/** Initial per-channel message-count credit. Independent of the byte budget:
 *  many tiny frames within a normal byte window can still bury the receive loop
 *  in dispatch work. Grows alongside the byte window from the same BDP probe —
 *  the receiver derives bytes-in-flight and msgs-in-flight samples per RTT,
 *  each saturating its own window independently. */
export const CREDIT_MSG_WINDOW_INITIAL = 100

/** Hard cap on the adaptive message-count window. The self-utilisation gate in
 *  `ReceiveCredit.onPingAck` stops growth long before this on hosts that can't
 *  sustain the dispatch rate. */
export const CREDIT_MSG_WINDOW_MAX = 50_000
/** See `WIRE_RECV_BACKLOG_BASE_BYTES`: a peer may have a whole window's frames unprocessed on top. */
export const WIRE_RECV_BACKLOG_BASE_FRAMES = CREDIT_MSG_WINDOW_MAX

/** Floor on the gap between consecutive BDP probes. On a fat-pipe-long-latency link
 *  RTT alone paces the probes; on loopback (RTT ≈ 1 ms) this prevents thousands of
 *  ping round-trips per second of event-loop churn for no estimator benefit. */
export const BDP_PING_MIN_INTERVAL_MS = 50

/** Ceiling for the adaptive probe interval — keeps a converged link's BDP probes
 *  rare without ever freezing them, so a rate change is rediscovered within this. */
export const BDP_PING_MAX_INTERVAL_MS = 10_000

/** Rolling window over which `SelfTime` measures telefunc's own contribution to the
 *  event loop (telefunc-side self-time vs wall-clock). 1 s captures recent
 *  pressure without lingering on stale history. */
export const FC_SELF_TIME_WINDOW_MS = 1000

/** How much a page's channel sends between macrotask yields, so its browser keeps the wire fed (see `SendCredit`). */
export const FC_PAGE_YIELD_BYTES = 64 * 1024

/** Self-utilisation threshold above which the flow-control sender yields a
 *  macrotask before its next send, and above which the receiver-side BDP gate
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
/** Start the next POST after 40,000 messages, including when small messages take little of the byte budget. */
export const UPLOAD_ROTATE_MESSAGES = 40_000
/** Cap each POST at 50,000 messages, allowing 10,000 more while the next POST opens. */
export const UPLOAD_MAX_MESSAGES = 50_000

assert(UPLOAD_ROTATE_BYTES + UPLOAD_HANDOFF_MAX_BYTES <= UPLOAD_MAX_BODY_BYTES)
assert(UPLOAD_ROTATE_MESSAGES <= UPLOAD_MAX_MESSAGES)
