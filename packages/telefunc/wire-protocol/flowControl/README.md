# Flow control

Internal wire scheduling, path estimation, and per-channel credit (`WIRE_VERSION = 9`).

## Feedback, and who pays for it

Each direction of a wire has a sender, which learns the path (`PathEstimate`), and a receiver, which reports what it read (`Ingress`). A report costs the receiver a message of its own, and on SSE batch POSTs a request, so wherever it can wait it rides a message the receiver sends anyway.

- A **mark** is a `RECEIPT_REQ` the sender puts behind the bytes it handed. A **prompt** mark's receipt goes as the receiver's task ends, unless a message formed first takes it along. A **riding** mark carries the sender's clock behind lossy values, and its receipt waits for whatever the receiver sends next. An **ask** names channels whose credit ran out, or none where data waits for the path's room: its receipt is urgent.
- The **receipt** is the one cumulative `RECEIPT` an `Ingress` owes: the bytes read, the newest mark's timing, the channels its side let go, and grant rows. It rides the next message its side forms (`takeRider()`), in parts where a message has too little room for all of it, or goes as the task ends where it can't wait. A receipt that would tell the sender nothing new doesn't go.
- Prompt marks go once enough is unmarked (`prompts()`), and a cadence apart while the path is `measuring` or `contested`, as new bytes go and the feedback floor allows. Data that waits for room asks at once unless a receipt is asked for already; where receipts ride batch POSTs, a prompt out doesn't count.
- A channel whose credit ran out is named in the wire's next `RECEIPT_REQ` (`Demands`); one out of bytes waits behind its frames still queued on a WebSocket or HTTP stream, so its receiver reads them first. The receiver grows the windows, and grants at once where they grew or where a grant it made is missing; else it grants as it consumes (`ReceiveCredit`).
- The receiver promotes a riding mark's receipt where riding marks spread out past their sends (`Ingress.marked()`): a queue the calm sender can't see is reported.
- The heartbeat: the page sends a bare `PING` once a ping interval passes without sending or without receiving, and the server answers each with a bare `PONG`, which a rider owed can share.

## Sender states

```
calm ──prompt mark, no rate──▶ measuring ──2 quiet rounds, rate measured──▶ calm
any  ──queue, or lossy value held once measured──▶ contested ──4 quiet rounds, none held──▶ calm
```

A **queue** is a forward leg past its least by more than `max(QUEUE_SLACK_MS, baseRtt / 4)` where arrivals spread out past their sends. A **quiet round** is a timed receipt with no queue, a cadence after the last. A `calm` path takes a lossy value where it is empty or has room. A `measuring` path with a rate and a `contested` one pace lossy values (`takesLossy()`) through a gain cycle, a cadence a round, `[1.25, 0.75, 1, 1, 1, 1, 1, 1]` as in BBR's ProbeBW: its probe round repeats while no queue stands and it raised the capacity or held a value back. A path that comes back from idle paces them at 1.25× its prior capacity till a receipt confirms or replaces it. A value that finds no room waits in its `LossyStream`, where a newer one takes the place of those waiting once they fall behind the path (`fallsBehind()`).

The capacity is the fastest delivery rate of the last ten receipts that measured one (`sampled()`): what was read since the mark went, over the longer of the span its sends took and the span its receipts took. A rate of only what the sender had may raise it, never lower it. An ask's busy run can raise it too (`time()`).

## Components

| Name | File | Responsibility |
|---|---|---|
| `WireMux` | `flowControl/WireMux.ts` | Round-robin per-channel outbound lanes; control frames bypass it (`StreamSender.seal` drains lanes before its last frame). |
| `PathEstimate` | `flowControl/PathEstimate.ts` | Sender-side flight tracking, base RTT, delivery rate, state, piece sizing, which mark is due, and lossy pacing (`room()`, `sizes()`, `takeDueMark()`, `takesLossy()`, `fallsBehind()`). |
| `Ingress` | `flowControl/Ingress.ts` | Receiver-side byte frontier, mark timestamps, the spread alarm (`marked()`), the channels its side let go (`release()`), and the one cumulative rider (`takeRider()`). |
| `Demands` | `flowControl/Demands.ts` | Batches credit-starved channel IDs into one `RECEIPT_REQ`, each behind its queued frames. |
| `ReceiveCredit` / `SendCredit` | `flowControl/{Receive,Send}Credit.ts` | Per-channel cumulative byte/message credit windows (grows to ~3 rounds when starved, within memory limits). |
| `LossyStream` | `channel/LossyStream.ts` | Per-channel latest-wins mailbox for `lossy: true` sends; drops stale queued values when the path falls behind. |
| `SelfTime` | `flowControl/SelfTime.ts` | Telefunc's share of a channel's wall-clock time, which both credit directions read. |
| `Fragments` | `wire/fragments.ts` | Reassembles `PIECE` frames per channel and for the wire. |
| `SocketSender` / `StreamSender` | `wire/{Socket,Stream}Sender.ts` | WebSocket and HTTP-stream (SSE down / streaming upload up) frame writers. |

## Directions

```
                client                                    server
  WS up         SocketSender ── messages ──────────────▶  Fragments, Ingress
  WS down       Fragments, Ingress ◀──────── messages ──  SocketSender
  SSE down      Fragments, Ingress ◀────────── events ──  StreamSender
  SSE up stream StreamSender ── upload records ────────▶  Fragments, Ingress
  SSE up batch  outbox ── batch POSTs ─────────────────▶  frames in order
```

## Key invariants

- **Zero-copy broadcast fan-out:** Shared `PublishBody` buffers are passed to each socket without copying (Descriptor + payload messages on WS). Runtimes whose `send()` copies (Deno, Bun) or lacks `bufferedAmount` (workerd) account copies against `maxMemory`.
- **Inline client WS pieces:** Client pieces carry their bytes inline (Cloudflare bills per incoming WS message).
- **Cold start & measured floor:** Before a delivery rate is measured, send-ahead starts at 64 KiB and grows by acknowledged bytes. Once measured, send-ahead before subtracting bytes in flight stays at least 64 KiB, and `rate × max(4 × (baseRtt + ackGap), 2 × WIRE_TURN_MS)` bytes where that is more.
- **Batch POST cadence:** By default, regular frames and `flow-control` receipts are due at `max(now + 50 ms, lastPostStart + 300 ms)`, and the heartbeat `PING` after its hold (half a ping interval). Control and `urgent-flow-control` frames are due at once, as is a whole POST's worth: a due POST goes as the task ends without waiting out the throttle, or when the POST in flight returns. `acknowledgement` grants ride on the next POST. A `413` halves the POST limit and its frames go again in smaller POSTs, after any `Retry-After`; no frame is split.
