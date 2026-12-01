# Flow control

How a wire's bytes are scheduled, measured and paced. For maintainers; users read the docs pages.

## The pieces

| Name | File | What it does |
|---|---|---|
| `WireMux` | `flowControl/WireMux.ts` | What one direction of a wire holds back till its turn: a lane per channel, the lanes taking turns in order, `FIN` last. Its users send the wire's control frames ahead of it. |
| `PathEstimate` | `flowControl/PathEstimate.ts` | One direction as its sender knows it: bytes handed and said read, the base round trip of its marks, and the capacity measured between two marks of one busy interval. It sizes the room (`room()`), the lossy pace (`takesLossy()`) and when lossy values fall behind (`fallsBehind()`). |
| `Ingress` | `flowControl/PathEstimate.ts` | The same direction as its receiver reads it: the bytes read, when its marks arrived, and the grants its channels owe. It sends them in one `RECEIPT`. It runs no estimate of its own. |
| `Demands` | `flowControl/PathEstimate.ts` | The channels whose credit ran out this task, sent in one `RECEIPT_REQ` with the base round trip. |
| `ReceiveCredit` | `flowControl/ReceiveCredit.ts` | What a channel lets its peer send: cumulative byte and message limits. A window the sender says it ran out of grows to what this side consumes in three of the sender's rounds, while memory allows. |
| `SendCredit` | `flowControl/SendCredit.ts` | What a channel may send: the limits its peer granted. |
| `LossyStream` | `channel/LossyStream.ts` | A channel's lossy sends, kept in a mailbox until the path has room; a newer value takes the place of one that fell behind. |
| `Fragments` | `wire/fragments.ts` | Puts frames sent in `PIECE`s back together: one partial per channel, and one for the wire. |
| `SocketSender` | `wire/SocketMessages.ts` | Sends one WebSocket's frames, each way the same: small frames of one task in one message, larger ones in `PIECE`s, a shared publish body untouched. |

## The wire's feedback (`WIRE_VERSION = 7`, 33 tags)

Every frame starts with the same 7 bytes: `u8 tag`, `u16 ix`, `u32 seq`.

- `PIECE` (`0x0a`): part of a frame too large for one turn. `ix` and `seq` are its route, or 0; then `u32 kind << 30 | total`, then at least one byte of the frame.
  - A WebSocket sends one message per piece: header and slice together.
  - A shared `PublishBody` going to many pages is never copied. Its pieces go as two messages each: the 11-byte descriptor, then the body's own bytes.
  - An SSE event, or an upload record, carries one piece.
- `RECEIPT` (`0x0b`): what the receiver read. `seq` is its frontier in bytes (mod 2^32). Then `u8 flags`:
  - bit 0: a timing echo (12 B).
  - bit 1: a rate span between two marks (8 B), only with bit 0.
  - Then any number of 14-byte grant rows, one per channel.
- `RECEIPT_REQ` (`0x0c`): a mark, `seq` its id (never 0). It may carry the base round trip in µs and a 3-byte row per credit-starved channel.

The frontier counts each record as its carrier carries it: a WebSocket frame's bytes, without the `LENGTH` a message puts ahead of it, an SSE event's `8 + ceil(4n / 3)`, an upload record's `4 + n`. A `RECEIPT`, a `RECEIPT_REQ` and a bare `PING` or `PONG` count for nothing, or the feedback would count itself.

The round trip is `(a − s) − (w − r)`: the receipt's arrival minus the mark's send, less how long the receiver held it. A forward leg past its least is a queue. Capacity is sampled only from rounds that measured the path: data waited for room, a queue stood, the path spread the round out, or a train of at least `WIRE_MARK_MIN_BYTES`.

## The five directions

```
              page                                       server
  WS ↑        SocketSender ── messages ───────────────▶  Fragments, Ingress
  WS ↓        Fragments, Ingress  ◀──────── messages ──  SocketSender
  SSE ↓       Fragments, Ingress  ◀──────── events ────  EventStream (WireMux)
  SSE ↑ stream  WireMux ── upload records ────────────▶  Fragments, Ingress
  SSE ↑ batch   outbox ── POST every ≥ 300 ms ────────▶  frames read in order

  RECEIPT and RECEIPT_REQ go the other way on the same wire; a page on batch POSTs sends its SSE ↓ receipts in them.
```

Each streamed direction has one `PathEstimate` at its sender and one `Ingress` at its receiver. A batch POST's frames count toward no receipt, as a POST tried again would count twice: batch POSTs size themselves instead (`SseTransport.sizePosts`).

## What must hold

These protect things users feel. Each was measured; change them only with the same measurement.

- **Zero-copy fan-out.** A shared `PublishBody` is never gathered into another message nor copied per page.
- **One WebSocket message per piece the page sends.** Cloudflare bills incoming WebSocket messages, so only shared bodies use two.
- **Unmeasured slow start + two-turn measured floor.** Before a rate is measured, `room()` starts at `WIRE_SEND_AHEAD_MIN_BYTES + took − flight` (64 KiB, doubling each round trip) so control frames never wait 20 s behind a 1 MiB frame on a 400 kbit/s link, with a mark behind each lossy value deep in that burst. Once measured, `room()` keeps at least `max(4 × (baseRtt + gap), 2 × WIRE_TURN_MS)` of `rate` in flight so fast loopback links never starve their own rate estimate.
- **The batch POST cadence.** An ordinary frame, a receipt among them, goes by `max(now + 50 ms, last POST start + 300 ms)`, as on `main`: 100 sends 5 ms apart take 3 POSTs. A `control` or `urgent-flow-control` frame goes as its task ends, with the demands that task raised. An `acknowledgement` (a grant nobody asked for) rides the next POST and causes none. Every frame that isn't data rides the next POST, however much data waits ahead of it. A `PathEstimate` fed by batched receipts floors its feedback gap at `max(0, 0.9 × (sseFlushThrottle − ssePostIdleFlushDelay))`: 225 ms at the defaults.
- **413 and `Retry-After`.** A POST refused for its size goes again in smaller POSTs once the wait is out; a single frame too large alone is refused to the channel, never split across POSTs.

These are tuning, and may move with a benchmark:

- `WIRE_TURN_MS`, `WIRE_PIECE_MIN_BYTES` and `WIRE_PIECE_MAX_BYTES`: how large a turn is.
- `WIRE_MARK_MIN_BYTES` and `WIRE_MARK_GAP_MS`: how often a sender marks.
- `LOSSY_GAIN`, `LOSSY_DRAIN_GAIN` and `BUSY_ROUNDS` in `PathEstimate`.
- `SSE_POST_TARGET_MS`: how long a batch POST is sized to take.
