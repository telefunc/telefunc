# Flow control

Internal wire scheduling, path estimation, and per-channel credit (`WIRE_VERSION = 9`).

## Components

| Name | File | Responsibility |
|---|---|---|
| `WireMux` | `flowControl/WireMux.ts` | Round-robin per-channel outbound lanes; control frames bypass it (`StreamSender.seal` drains lanes before its last frame). |
| `PathEstimate` | `flowControl/PathEstimate.ts` | Sender-side flight tracking, base RTT, delivery rate, piece sizing, and lossy pacing (`room()`, `sizes()`, `takesLossy()`, `fallsBehind()`, `takeDueMark()`). |
| `Ingress` | `flowControl/PathEstimate.ts` | Receiver-side byte frontier, mark timestamps, and batched `RECEIPT` emission. |
| `Demands` | `flowControl/PathEstimate.ts` | Batches credit-starved channel IDs into one `RECEIPT_REQ`. |
| `ReceiveCredit` / `SendCredit` | `flowControl/{Receive,Send}Credit.ts` | Per-channel cumulative byte/message credit windows (grows to ~3 rounds when starved, within memory limits). |
| `LossyStream` | `channel/LossyStream.ts` | Per-channel latest-wins mailbox for `lossy: true` sends; drops stale queued values when the path falls behind. |
| `Fragments` | `wire/fragments.ts` | Reassembles `PIECE` frames per channel and for the wire. |
| `SocketSender` / `StreamSender` | `wire/{Socket,Stream}Sender.ts` | WebSocket and HTTP-stream (SSE down / streaming upload up) frame writers. |

## Directions

```
                client                                    server
  WS up         SocketSender ── messages / CF upload POSTs ▶  Fragments, Ingress
  WS down       Fragments, Ingress ◀──────── messages ──  SocketSender
  SSE down      Fragments, Ingress ◀────────── events ──  StreamSender
  SSE up stream StreamSender ── upload records ────────▶  Fragments, Ingress
  SSE up batch  outbox ── POST (≥ 300 ms cadence) ─────▶  frames in order
```

## Key invariants

- **Zero-copy broadcast fan-out:** Shared `PublishBody` buffers are passed to each socket without copying (Descriptor + payload messages on WS). Runtimes whose `send()` copies (Deno, Bun) or lacks `bufferedAmount` (workerd) account copies against `maxMemory`.
- **Single-message client WS pieces:** Client-to-server WebSocket pieces go as one message per piece (Cloudflare bills per incoming WS message).
- **Cold start & measured floor:** Before a delivery rate is measured, `room()` starts at 64 KiB and grows by acknowledged bytes. Blocking sends trigger an urgent `RECEIPT_REQ` only when lossy or when receipts have a non-zero batch cadence (`feedbackFloor > 0`), avoiding premature slow-start exit on WebSockets. Once measured, `room()` keeps at least `rate × max(4 × (baseRtt + ackGap), 2 × WIRE_TURN_MS)` bytes in flight.
- **Batch POST cadence:** Regular frames batch at `max(now + 50 ms, lastPostStart + 300 ms)`. Control and `urgent-flow-control` frames flush immediately; unsolicited grants ride on the next POST. `413` / `Retry-After` shrinks POST batches without splitting individual frames.
