# Flow control

How a wire's bytes are scheduled, measured and paced. For maintainers; users read the docs pages.

## The pieces

| Name | File | What it does |
|---|---|---|
| `WireMux` | `flowControl/WireMux.ts` | What one direction of a wire holds back till its turn: a lane per channel, the lanes taking turns in order, `FIN` last. Its users send the wire's control frames ahead of it. |
| `PathEstimate` | `flowControl/PathEstimate.ts` | One direction as its sender knows it: bytes handed and said read, the base round trip of its marks, and the capacity measured between two marks of one busy run. It sizes the room (`room()`), the pieces, turns and whole frames its sender hands (`sizes()`), the lossy pace (`takesLossy()`) and when lossy values fall behind (`fallsBehind()`), the page's waiting sends among them, and says when a mark or an ask is due (`takeDueMark()`). |
| `Ingress` | `flowControl/PathEstimate.ts` | The same direction as its receiver reads it: the bytes read, when its marks arrived, and the grants its channels owe. It sends them in one `RECEIPT`. It runs no estimate of its own. |
| `Demands` | `flowControl/PathEstimate.ts` | The channels whose credit ran out this task, sent in one `RECEIPT_REQ` with the path's round. |
| `ReceiveCredit` | `flowControl/ReceiveCredit.ts` | What a channel lets its peer send: cumulative byte and message limits. A window the sender says it ran out of grows to what this side consumes in three of the sender's rounds, while memory allows. |
| `SendCredit` | `flowControl/SendCredit.ts` | What a channel may send: the limits its peer granted. |
| `LossyStream` | `channel/LossyStream.ts` | A channel's lossy sends, the server's and the page's alike, kept in a mailbox until the path has room (`takesLossy()`), woken by `RoomWakes` as the path takes more or its pace lets the next go, the mailboxes waiting on one wire taking its room a value each in turn; a newer value takes the place of those waiting once they fall behind, a mailbox that stood full past a round trip and its slack among them, however fast values went out of it. |
| `Fragments` | `wire/fragments.ts` | Puts frames sent in `PIECE`s back together: one partial per channel, and one for the wire. |
| `SocketSender` | `wire/SocketSender.ts` | Sends one WebSocket's frames, each way the same: small frames of one task in one message, larger ones in `PIECE`s, a shared publish body untouched. |
| `StreamSender` | `wire/StreamSender.ts` | Sends one direction over an HTTP stream that asks for more as it reads: the SSE event stream down, the streaming upload up. It writes only while the stream asks, the wire's own frames first, and hands what one pass wrote: in one chunk on the upload; on the event stream in chunks of whole events up to 48 KiB of frames, a larger event 48 KiB at a time. |

## The wire's feedback (`WIRE_VERSION = 7`, 33 tags)

Every frame starts with the same 7 bytes: `u8 tag`, `u16 ix`, `u32 seq`.

- `PIECE` (`0x0a`): part of a frame too large for one turn while another lane waits, or to go whole. `ix` and `seq` are its route, or 0; then `u32 kind << 30 | total`, then at least one byte of the frame.
  - A WebSocket sends one message per piece: header and slice together.
  - Telefunc never copies a shared `PublishBody` going to many pages, though Deno and Bun copy what their `send()` is handed. Its pieces go as two messages each: the 11-byte descriptor, then the body's own bytes.
  - An SSE event, or an upload record, carries one piece.
- `RECEIPT` (`0x0b`): what the receiver read. `seq` is its frontier in bytes (mod 2^32). Then `u8 flags`:
  - bit 0: a timing echo (12 B).
  - bit 1: a rate span between two marks (8 B), only with bit 0.
  - Then any number of 14-byte grant rows, one per channel.
- `RECEIPT_REQ` (`0x0c`): a mark, `seq` its id (never 0). It may carry a demand: the round in µs and a 3-byte row per credit-starved channel. A demand of no rows says the wire's room ran out. Its receipt goes as the receiver's task ends, in one `RECEIPT` with every grant that task owes; a demand's is `urgent-flow-control`.

The frontier counts each record as its carrier carries it: a WebSocket frame's bytes, without the `LENGTH` a message puts ahead of it, an SSE event's `8 + ceil(4n / 3)`, an upload record's `4 + n`. A `RECEIPT`, a `RECEIPT_REQ` and a bare `PING` or `PONG` count for nothing, or the feedback would count itself. The room, a turn, the largest whole frame and a lossy value's pace count the same way: an SSE event stream admits a frame, or cuts its piece, by its event's bytes.

The round trip is `(a − s) − (w − r)`: the receipt's arrival minus the mark's send, less how long the receiver held it. A forward leg past its least is a queue where the arrivals between two marks fell `QUEUE_SLACK_MS` further behind their sends; else it is the reader's own delay, which the feedback gap takes. `baseRtt`, the base round trip, is the least of the last `LOSSY_RTT_WINDOW_MS` of each mark's forward leg plus the least way back of that window, so a receipt that waited on its way back (in a page's POST outbox) doesn't raise it, while a peer clock that drifts or a route that changed shows within the window. The peer's u32 millisecond clock is read on from each timing to the next, so it may wrap. A path that stood empty past that window with no receipt timing it measures anew from the cold window as its next busy run starts. Capacity is sampled only from rounds that measured the path: data waited for room, a queue stood, the path spread the round out, or a train of at least `WIRE_MARK_MIN_BYTES`. An ask also bounds it from below: its busy run's bytes over the time from the run's first byte to the end of the round trip of the ask, or of the later mark a receipt that read past the ask times.

## The five directions

```
              page                                       server
  WS ↑        SocketSender ── messages ───────────────▶  Fragments, Ingress
  WS ↓        Fragments, Ingress  ◀──────── messages ──  SocketSender
  SSE ↓       Fragments, Ingress  ◀──────── events ────  StreamSender
  SSE ↑ stream  StreamSender ── upload records ───────▶  Fragments, Ingress
  SSE ↑ batch   outbox ── POST every ≥ 300 ms ────────▶  frames read in order

  RECEIPT_REQ goes with the data, from its sender; RECEIPT comes back the other way, from its receiver. A page on
  batch POSTs sends its SSE ↓ receipts in them.
```

Each streamed direction has one `PathEstimate` at its sender and one `Ingress` at its receiver. A batch POST's frames count toward no receipt, as a POST tried again would count twice: batch POSTs size themselves instead (`SseTransport.sizePosts`).

## What must hold

These protect things users feel. Each was measured; change them only with the same measurement.

- **Zero-copy fan-out.** A shared `PublishBody` is never gathered into another message nor copied by Telefunc: each page's socket is handed the same body, or a subarray of it. A runtime whose `send()` copies what it is handed (Deno, Bun) makes one copy per page, which counts toward the copies' eighth of `maxMemory` till that page's receipt passes it. Cloudflare's workerd has no `bufferedAmount`, so what its sockets are handed counts there the same way.
- **One WebSocket message per piece the page sends.** Cloudflare bills incoming WebSocket messages, so only shared bodies use two.
- **Unmeasured slow start + two-turn measured floor.** Before a rate is measured, `room()` is the cold window, `WIRE_SEND_AHEAD_MIN_BYTES + (took − tookAtEmpty) − flight` (64 KiB plus what was read since the last busy run began, doubling each round trip), so control frames never wait 20 s behind a 1 MiB frame on a 400 kbit/s link, with a mark behind each lossy value deep in that burst. A wire blocked on it asks, and the receipt that answers comes at once. Once measured, `room()` keeps at least `max(4 × (baseRtt + ackGap), 2 × WIRE_TURN_MS)` of `rate` in flight, `ackGap` being the feedback gap, so fast loopback links never starve their own rate estimate.
- **The batch POST cadence.** An ordinary frame, a receipt among them, goes by `max(now + 50 ms, last POST start + 300 ms)`, as on `main`: 100 sends 5 ms apart take 3 POSTs. A `control` or `urgent-flow-control` frame starts a POST as its task ends, or once the POST out is answered, with the demands that task raised. An `acknowledgement` (a grant nobody asked for) rides: it goes in the next POST with room for it and starts none. Every queued frame that isn't data joins the next POST that goes while it fits under the learned size cap, however much data waits ahead of it. Each receipt tells the server's `PathEstimate` the floor of its carrier's feedback gap: `max(0, 0.9 × (sseFlushThrottle − ssePostIdleFlushDelay))` for one that came in a batch POST, 225 ms at the defaults, and 0 otherwise. While receipts cost a POST, the server marks only with a rate, once half the send-ahead is in flight, a floor apart.
- **413 and `Retry-After`.** A POST refused for its size goes again in smaller POSTs, its data once the wait is out; a single frame too large alone is refused to the channel, never split across POSTs.

These are tuning, and may move with a benchmark:

- `WIRE_TURN_MS`, `WIRE_PIECE_MIN_BYTES` and `WIRE_PIECE_MAX_BYTES`: how large a turn is.
- `WIRE_MARK_MIN_BYTES` and `WIRE_MARK_GAP_MS`: how often a sender marks.
- `LOSSY_GAIN`, `LOSSY_DRAIN_GAIN` and `BUSY_ROUNDS` in `PathEstimate`.
- `SSE_POST_TARGET_MS`: how long a batch POST is sized to take.

## Words

- **ask**: a `RECEIPT_REQ` that carries a demand. Its rows name the channels whose credit ran out; no rows means the wire's room ran out.
- **mark**: a `RECEIPT_REQ` without a demand: "time this point of my bytes". Nobody waits on it.
- **rides**: goes with the next request or message this side sends, and causes none.
- **round**: the time a grant or a receipt takes to act on the sender: the base round trip, plus the carrier's feedback gap. A demand's round is the base round trip plus how late receipts came back past their least, without the receiver's own delay, which a larger window only lengthens.
- **feedback gap**: what the carrier adds to an answer nobody asked for: 0 on a WebSocket and a streaming upload, the batch cadence for a mark, a heartbeat for a grant that rides.
- **send-ahead**: the bytes a wire may have in flight: 64 KiB, or what the path drains in four rounds.
- **cold window**: the send-ahead with no rate: 64 KiB plus what the path read since the last busy run began.
- **busy run**: what a sender hands from the moment bytes go onto an empty path, after a pass that ended with nothing waiting, till the next such moment. Only two marks of one run bound a rate.
