# Flow control

Internal wire scheduling, path estimation, and per-channel credit (`WIRE_VERSION = 9`).

## Vocabulary

- **Mark:** a `RECEIPT_REQ` the sender puts behind the bytes it handed; the receipt that answers it times the path.
- **Prompt mark:** a mark (index 0) whose receipt goes as the receiver's task ends: `flow-control`, or `urgent-flow-control` where it carries a demand.
- **Riding mark:** a mark (index 1, with the sender's u32 ms) behind lossy values, whose receipt waits for whatever the receiver sends next.
- **Rider:** the one cumulative `RECEIPT` an `Ingress` owes (frontier, the newest mark's timing, the channels its side let go, grant rows), built as a message forms (`Ingress.takeRider()`).
- **Heartbeat:** the page sends a bare `PING` once a ping interval passes without sending or without receiving, and the server answers every `PING` with a bare `PONG` (a due rider can share the message). An SSE `PING` held past its deadline while a batch POST is out goes alone.
- **`calm` / `measuring` / `contested`:** the sender's view of its path: no queue; a push with no rate measured yet; a queue, or a lossy value held for room.

## When feedback is due

Senders request feedback when a window fills or data waits. Receivers also report growing delay. A due frame can share a message with data.

1. **Prompt mark at half the send-ahead:** once `WIRE_MARK_MIN_BYTES` went unmarked and half of `room() + flight` is unmarked, at most every `WIRE_MARK_GAP_MS`. Before a rate is measured, the second mark of a busy run is prompt too, once the run has `WIRE_MARK_MIN_BYTES` in flight: its receipt's delivery rate spans the run from its start. While `measuring` or `contested`, one goes each cadence: `max(round, WIRE_MARK_GAP_MS, feedbackFloor)`.
2. **Blocked ask or demand:** data waiting for room asks for an urgent receipt, and a lossy value waiting for room gets a prompt mark. A blocked batch sender can ask again while an ordinary prompt is outstanding. Channels whose credit ran out are named in one `RECEIPT_REQ` per task (`Demands`). A demand marks the receiver's grant urgent. If the sender would run out of messages before a riding grant reaches it, the window can grow and a grant goes at once; if of bytes, the grant goes as `flow-control` on unbatched carriers and rides on SSE batch POSTs.
3. **Receiver spread alarm:** `Ingress.marked()` compares each riding mark's arrival with the last one's, against their send times. The spread is in units of `max(SPREAD_SLACK_MS, Δsent / 8)`. Past 1 twice in a row, or past 3 once, the receipt it owes is promoted to `flow-control`, so a queue the calm sender can't see is reported.
4. **Silence filler:** `PING` / `PONG`, which can carry any rider owed; an SSE `PING` that passes a batch POST in flight goes alone.

## Sender states

```
calm ──prompt mark, no rate──▶ measuring ──2 quiet rounds, rate measured──▶ calm
any  ──queue, or lossy value held once measured──▶ contested ──4 quiet rounds, none held──▶ calm
```

- A **queue** is a forward leg past its least by more than `max(QUEUE_SLACK_MS, baseRtt / 4)`, where arrivals spread out past their sends. A receipt's span also gives the forward leg of the mark it spans back to, so the first mark of a busy run, riding its first bytes onto a path with less than a mark's worth in flight, times the least. A **quiet round** is a timed receipt with no queue, a cadence after the last.
- **`calm` lossy values are ungated:** a value goes when the path is empty or `room() > 0`. On a calm path, a due prompt takes precedence over a riding mark; otherwise marks ride at most once per round trip or per `LOSSY_CONFIRM_SLACK_MS / 2`, whichever is longer.
- **`measuring` (once measured), `contested`, and a capacity on its prior pace lossy values.** A value that finds no room waits in its `LossyStream`, where a newer one replaces those waiting once the path would carry the last of them no sooner than `baseRtt + feedbackGap + LOSSY_CONFIRM_SLACK_MS` after the oldest began to wait. Each value counts its frame's bytes.

## Capacity: delivery rate and gain cycle

- **Delivery rate (BBR):** each timed receipt measures what was read since its mark went (`took − mark.tookAt`). It divides that by the longer of two spans: the sends' (`mark.at − mark.firstSentAt`) and the receipts' (`at − mark.deliveredAt`).
  - A rate of only what the sender had (nothing held, no queue, no spread) may raise the capacity but never lower it, and measures a path first only from `WIRE_MARK_MIN_BYTES` delivered.
  - Capacity tracks the fastest of ten accepted samples. A timed ask can raise the estimate.
  - A busy run begins when data goes after a pass that ended with nothing waiting, with every mark answered and less than `WIRE_MARK_MIN_BYTES` in flight. It is timed from its own start and counts only its own bytes, so a few unmarked bytes that went before it, which draw no receipt, take no idle time into its first rate.
- **Idle prior:** after an idle past `LOSSY_RTT_WINDOW_MS`, the capacity is kept as a prior. Lossy values go at 1.25× its pace until a receipt confirms or replaces it.
- **ProbeBW gain cycle (`GAIN_CYCLE = [1.25, 0.75, 1, 1, 1, 1, 1, 1]`):** one round per cadence. Two consecutive queue observations reduce the working rate by a quarter. A path that turns contested enters at 0.75×, which drains only while a queue stands (else 1×).
  - The 1.25× probe round repeats while no queue stands and it held a value back or raised the capacity, so a faster path is climbed round by round.
  - **Pipe-fill guard:** at a gain of 1× or more, the pace yields while less than `capacity × baseRtt` is in flight. A value that goes ahead of the pace leaves no debt: the pace runs on from it.
  - **Flight cap:** `capacity × (baseRtt + cadence + feedbackGap)`.

## Components

| Name | File | Responsibility |
|---|---|---|
| `WireMux` | `flowControl/WireMux.ts` | Round-robin per-channel outbound lanes; control frames bypass it (`StreamSender.seal` drains lanes before its last frame). |
| `PathEstimate` | `flowControl/PathEstimate.ts` | Sender-side flight tracking, base RTT, delivery rate, state, piece sizing, which mark is due, and lossy pacing (`room()`, `sizes()`, `takeDueMark()`, `takesLossy()`, `fallsBehind()`). |
| `Ingress` | `flowControl/Ingress.ts` | Receiver-side byte frontier, mark timestamps, the spread alarm (`marked()`), the channels its side let go (`release()`), and the one cumulative rider (`takeRider()`). |
| `Demands` | `flowControl/Demands.ts` | Batches credit-starved channel IDs into one `RECEIPT_REQ`. |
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
- **Batch POST cadence:** By default, regular frames and `flow-control` receipts are due at `max(now + 50 ms, lastPostStart + 300 ms)`, and the heartbeat `PING` after its hold (half a ping interval). Control and `urgent-flow-control` frames are due at once, as is a whole POST's worth: a due POST goes as the task ends without waiting out the throttle, or when the POST in flight returns. `acknowledgement` grants ride on the next POST. `413` / `Retry-After` shrinks POST batches without splitting individual frames.
