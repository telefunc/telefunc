export { LossyCarrier, piecePath }
export type { LossyPath }

import {
  LOSSY_CONFIRM_SLACK_MS,
  LOSSY_QUIET_BYTES,
  LOSSY_RTT_WINDOW_MS,
  LOSSY_WINDOW_GAIN,
  WIRE_PIECES_ACK_GAP_MS,
} from '../constants.js'
import { HEADER } from '../wire/header.js'
import { encode, type Receipt } from '../wire/frame.js'
import type { PieceSender } from './pieces.js'
import type { LossyStream } from '../channel/LossyStream.js'
import { LinkClock } from './LinkClock.js'
import { Fifo } from '../../utils/Fifo.js'
import { unrefTimer } from '../../utils/unrefTimer.js'

/** What a grant may add to its message past its own bytes: the LENGTH the frame before it gains, its own LENGTH once
 *  its ask follows it, and the ask. */
const GRANT_FRAMING_BYTES = 3 * HEADER

/** The sender of one direction of a wire, as its lossy carrier reads and asks it. */
interface LossyPath {
  /** Every byte handed to the socket. */
  readonly transmittedBytes: number
  /** The bytes sent and not yet handed: gathered, waiting for headroom, or the rest of a frame in pieces. */
  readonly reservedBytes: number
  /** The bytes the receiver confirmed by the reliable sender's own acknowledgements. */
  readonly confirmedBytes: number
  /** The longest from one receipt leaving its receiver to the next, given the least round trip `baseRtt`. */
  ackGapMs(baseRtt: number): number
  /** Sends a RECEIPT_REQ behind every frame lane `lane` has waiting, or with `null`, ahead of what waits where
   *  `asksAhead`. */
  ask(lane: number | null): void
  /** Whether an ask with no lane goes ahead of the frames waiting: on a path in order, every ask goes behind them. */
  readonly asksAhead: boolean
  /** Whether a value of `bytes` granted now goes in what the path sends next: a path that batches its frames takes
   *  them only into the batch it builds, where its selector would place them. */
  fitsNext(bytes: number): boolean
  /** A value waits for room: a path that batches its frames builds its next batch by its deadline. */
  roomWanted(): void
  /** Whether its link idles between batches, of the frames it builds or of what its window lets go before a receipt,
   *  given whether the window drained before the last receipt came. */
  idlesBetweenBatches(drained: boolean): boolean
}

/** The path of a WebSocket's sender: a value goes to the socket as it is granted, and the other end acknowledges within
 *  the pieces' ack gap, as the socket carries both ways at once. */
function piecePath(sender: PieceSender): LossyPath {
  return {
    get transmittedBytes() {
      return sender.transmittedBytes
    },
    get reservedBytes() {
      return sender.ungivenBytes + sender.waitingBytes
    },
    get confirmedBytes() {
      return sender.confirmedBytes
    },
    ackGapMs: () => WIRE_PIECES_ACK_GAP_MS,
    ask: (lane) => sender.ask(encode.receiptReq(), lane),
    asksAhead: true,
    fitsNext: () => true,
    roomWanted: () => {},
    idlesBetweenBatches: () => false,
  }
}

/** Paces one direction of a wire's lossy sends to what its receiver takes, as `RECEIPT`s report it. The streams with a
 *  value to send take turns, and a value goes only while what is handed past the receiver's frontier, and what is
 *  committed but not yet handed, stays within the bandwidth-delay product with its gain (`LinkClock.cap`). The rest
 *  waits in each stream's mailbox, where a newer value can take its place.
 *
 *  An ask follows each granted value's last byte, at most one every `WIRE_PIECES_ACK_GAP_MS`: one the throttle holds back
 *  goes at its end. So while values go, receipts come at least that often, as the window's `ackGap` term counts on, and a
 *  pause in the grants doesn't come back as a pause in the receipts a round trip later. While a probe's ask is
 *  unanswered, no other goes. A value refused for the window, with no ask outstanding, makes one go alone, so a receipt
 *  always comes to free the room. */
class LossyCarrier {
  private readonly clock: LinkClock
  private readonly path: LossyPath
  /** The streams with a value ready to go, in turn: an intrusive list through each stream's `prev` and `next`. */
  private head: LossyStream | null = null
  private tail: LossyStream | null = null
  private linked = 0
  /** The asks given to the sender and not yet handed to the socket, oldest first: whether each is a probe. */
  private readonly reserved = new Fifo<boolean>()
  private lastAskAt = Number.NEGATIVE_INFINITY
  /** An ask that was due when the throttle refused it, and the lane it follows, if any: it goes at the throttle's end. */
  private owed: { lane: number | null } | null = null
  /** When the pacer lets the next value go. */
  private pacerNextAt = 0
  /** Whether it ever granted: its frontier starts at the reliable sender's own then. */
  private active = false
  /** No value goes until all it sent is confirmed, and the next one is a probe: before its first round trip, and once
   *  that expired while it kept sending. */
  private refreshing = true
  /** A value waited for the window, the pacer or its path's batch since the last grant: the link idling meanwhile was
   *  the carrier's, not the producer's. */
  private heldBack = false
  private turning = false
  /** Its path builds a batch that goes at once: an ask due meanwhile goes behind the batch's last value. */
  private filling = false
  private timer: ReturnType<typeof setTimeout> | null = null
  private timerAt = Number.POSITIVE_INFINITY
  private closed = false

  constructor(path: LossyPath) {
    this.path = path
    this.clock = new LinkClock((baseRtt) => path.ackGapMs(baseRtt))
  }

  /** Whether a mailbox of `bytes`, its oldest value sent at `oldestAt`, holds more than the streams sharing the wire
   *  drain within the slack while its receiver is behind; or, unless its link idles between batches, more than they
   *  drain within a round trip, a receipt's batching and the slack, while its oldest value waited a round trip and the
   *  slack. */
  fallsBehind(bytes: number, oldestAt: number, now: number): boolean {
    const rate = this.clock.paceRate(now)
    if (rate === 0) return false
    const drainMs = (bytes * Math.max(1, this.linked)) / rate
    // Its receiver showed a queue past what a page that keeps up waits, or stopped answering.
    if (this.clock.overloaded || now >= this.clock.stallAt()) return drainMs > LOSSY_CONFIRM_SLACK_MS
    // Its link idles between the batches: the rate measures the batching, not the link, and the window grows by each.
    if (this.clock.idling) return false
    const { baseRtt } = this.clock
    return (
      drainMs > baseRtt + this.clock.ackGap + LOSSY_CONFIRM_SLACK_MS &&
      now - oldestAt > baseRtt + LOSSY_CONFIRM_SLACK_MS
    )
  }

  /** Whether nothing took the place of another value since `replacedAt` for a round trip and the slack. */
  keepsUpSince(replacedAt: number, now: number): boolean {
    return now - replacedAt > this.clock.baseRtt + LOSSY_CONFIRM_SLACK_MS
  }

  /** `stream` has a value it may send: it joins the rotation, and takes its turn. */
  ready(stream: LossyStream): void {
    if (this.closed) return
    if (!this.isLinked(stream)) this.link(stream)
    this.turn()
  }

  /** `stream` leaves the rotation. */
  leave(stream: LossyStream): void {
    if (!this.isLinked(stream)) return
    const { prev, next } = stream
    if (prev === null) this.head = next
    else prev.next = next
    if (next === null) this.tail = prev
    else next.prev = prev
    stream.prev = stream.next = null
    this.linked--
  }

  /** The streams take turns while the window allows: each grants its next value and goes to the back. */
  turn(): void {
    if (this.closed || this.turning || this.head === null) return
    this.turning = true
    try {
      this.grantWhileAllowed(performance.now())
    } finally {
      this.turning = false
    }
    this.arm(performance.now())
  }

  /** Its path builds a batch that goes at once: the values the window admits go in it, and one ask goes behind the last,
   *  whatever the throttle, since the batch after it goes a throttle later at the earliest. An ask behind its first
   *  value would leave the rest unconfirmed until the next batch's, which the window would then have to make room for. */
  fill(): void {
    this.filling = true
    try {
      this.turn()
    } finally {
      this.filling = false
    }
    if (this.owed !== null) this.payOwedAsk(this.owed, performance.now())
  }

  /** Rounds of the rotation, each stream that may send granting its next value, until the window refuses one or none
   *  is ready. A stream whose channel can't send now keeps its place. */
  private grantWhileAllowed(now: number): void {
    this.activate()
    for (let granted = true; granted; ) {
      granted = false
      for (let stream = this.head; stream !== null; ) {
        const next = stream.next
        if (!stream.hasValue()) this.leave(stream)
        else if (stream.canGo()) {
          const bytes = stream.choose(now)
          // Refused for the window, it asks alone, so that a receipt comes to free the room.
          if (!this.admits(bytes, now)) {
            this.holdBack()
            this.askAlone(now)
            return
          }
          if (!this.path.fitsNext(bytes)) {
            this.holdBack()
            this.path.roomWanted()
            return
          }
          this.grant(stream, bytes, now)
          granted = true
        }
        stream = next
      }
    }
  }

  /** A value waits: the link idling meanwhile is the carrier's. */
  private holdBack(): void {
    // Draining for a probe, it sends only asks: no rate spans that.
    if (this.refreshing) this.clock.idleUntil(this.path.transmittedBytes + this.path.reservedBytes)
    else this.heldBack = true
  }

  /** Grants the value `stream` chose, of `bytes`, and sends it to the back. */
  private grant(stream: LossyStream, bytes: number, now: number): void {
    const committed = this.path.transmittedBytes + this.path.reservedBytes
    // With at most control frames in flight, the link was idle: no rate spans that, unless values were held back for a
    // link that idles between batches, whose rate measures the batching.
    const batched = this.heldBack && this.clock.idling
    if (!batched && committed - this.clock.frontier <= LOSSY_QUIET_BYTES) this.clock.idleUntil(committed)
    this.heldBack = false
    const probe = this.probes(now)
    if (probe) this.refreshing = false
    stream.grant()
    this.leave(stream)
    if (stream.hasValue()) this.link(stream)
    const rate = this.clock.paceRate(now)
    // A link that idles between batches takes each batch at once: the pacer has nothing to spread.
    if (rate > 0 && !this.clock.idling)
      this.pacerNextAt = Math.max(this.pacerNextAt, now) + bytes / (LOSSY_WINDOW_GAIN * rate)
    this.askBehind(stream.lane, probe, now)
  }

  /** Whether a stream has a value the window admits now, as its mailbox holds it. */
  hasReady(): boolean {
    const now = performance.now()
    for (let stream = this.head; stream !== null; stream = stream.next) {
      if (stream.hasValue() && stream.canGo() && this.admits(stream.nextBytes(), now)) return true
    }
    return false
  }

  /** Its path changed under the same count of bytes: the frontier and what was sent stay, what the old path measured
   *  goes, the next value probes the new one, and the ask throttle starts over. */
  repath(): void {
    this.clock.restart(this.clock.frontier, this.path.transmittedBytes + this.path.reservedBytes)
    this.refreshing = true
    this.lastAskAt = Number.NEGATIVE_INFINITY
    this.owed = null
  }

  /** Its frontier starts at what the reliable sender knows the receiver took, and what was in flight then is asked
   *  about at once. */
  private activate(): void {
    if (this.active) return
    this.active = true
    const { confirmedBytes, transmittedBytes, reservedBytes } = this.path
    this.clock.restart(confirmedBytes, transmittedBytes + reservedBytes)
    if (transmittedBytes - confirmedBytes > LOSSY_QUIET_BYTES) this.askAlone(performance.now())
  }

  /** Whether a value of `bytes` may go now. Alone, past the window, it goes once nothing is in flight. */
  private admits(bytes: number, now: number): boolean {
    if (now < this.pacerNextAt || now >= this.clock.stallAt()) return false
    const held = this.flight() + this.path.reservedBytes
    // Drained for a probe, the next value is it: it waits out the ask throttle, which a short round trip is within.
    if (this.refreshing) return held <= LOSSY_QUIET_BYTES && this.probes(now)
    if (held === 0) return true
    return held + bytes + GRANT_FRAMING_BYTES <= this.clock.cap(now)
  }

  /** Whether the value granted now measures the round trip: at most control frames are in flight and its least round
   *  trip is unmeasured or half its window old. */
  private probes(now: number): boolean {
    if (this.flight() + this.path.reservedBytes > LOSSY_QUIET_BYTES || this.reserved.length > 0 || this.clock.asking)
      return false
    if (now - this.lastAskAt < WIRE_PIECES_ACK_GAP_MS) return false
    return this.clock.baseRtt === 0 || now - this.clock.baseRttAt >= LOSSY_RTT_WINDOW_MS / 2
  }

  private flight(): number {
    return this.path.transmittedBytes - this.clock.frontier
  }

  /** Asks behind the frames lane `lane` holds, unless an outstanding probe forbids it; within the throttle, owes it. */
  private askBehind(lane: number | null, probe: boolean, now: number): void {
    if (this.clock.probeOutstanding || this.reserved.peek() === true) return
    if (!probe && (this.filling || now - this.lastAskAt < WIRE_PIECES_ACK_GAP_MS)) return this.owe(lane)
    this.sendAsk(lane, probe, now)
  }

  /** A refused value asks alone, so that a receipt comes to free the room. Past a batched path's outstanding ask it
   *  asks again, since its receiver answers only the asks it holds when its batch goes, until the receiver stalls. Past
   *  the one ask that waits behind the rest of a frame in pieces, with none outstanding, it goes ahead of that rest. */
  private askAlone(now: number): void {
    if (this.flight() === 0) return
    if (this.reserved.length > 0) {
      if (!this.path.asksAhead || this.reserved.length > 1 || this.reserved.peek() === true || this.clock.asking) return
    } else if (this.clock.asking && (this.clock.ackGap <= WIRE_PIECES_ACK_GAP_MS || !this.mayAskAgain(now))) return
    if (this.filling || now - this.lastAskAt < WIRE_PIECES_ACK_GAP_MS) return this.owe(null)
    this.sendAsk(null, false, now)
  }

  private mayAskAgain(now: number): boolean {
    return !this.clock.probeOutstanding && now < this.clock.stallAt()
  }

  private owe(lane: number | null): void {
    if (this.owed === null) this.owed = { lane }
    else if (lane !== null) this.owed.lane = lane
  }

  /** The ask held back goes, unless nothing is left to cover, a probe's ask is out or the receiver stalled. */
  private payOwedAsk({ lane }: { lane: number | null }, now: number): void {
    this.owed = null
    if (this.flight() + this.path.reservedBytes > 0 && this.mayAskAgain(now) && this.reserved.peek() !== true)
      this.sendAsk(lane, false, now)
  }

  private sendAsk(lane: number | null, probe: boolean, now: number): void {
    this.owed = null
    this.lastAskAt = now
    this.reserved.push(probe)
    this.path.ask(lane)
  }

  /** The socket was handed the message with the oldest reserved ask. */
  askHanded(now: number): void {
    const probe = this.reserved.shift()
    if (probe === undefined) return
    this.clock.asked(this.path.transmittedBytes, now, probe)
  }

  /** Its path took back what it handed past `transmitted`, to send it again: the asks handed with it go unanswered,
   *  and the carrier asks anew behind what goes again. */
  unsent(transmitted: number): void {
    this.clock.unasked(transmitted)
  }

  /** Takes a RECEIPT that arrived at `now`; false where it says more arrived than was sent. */
  receipt(receipt: Receipt, now: number): boolean {
    if (!this.active) return true
    if (!this.clock.receipt(receipt, this.path.transmittedBytes, now)) return false
    const quiet = this.flight() <= LOSSY_QUIET_BYTES
    // With nothing ready and at most control frames in flight, the link is idle until the next grant: no rate spans that.
    if (this.head === null && quiet) this.clock.idleUntil(this.path.transmittedBytes)
    this.clock.batches(this.path.idlesBetweenBatches(this.heldBack && quiet))
    if (!this.refreshing && this.clock.baseRtt > 0 && now - this.clock.baseRttAt >= LOSSY_RTT_WINDOW_MS)
      this.refreshing = true
    this.turn()
    return true
  }

  /** Arms its one timer for the soonest of the pacer, the ask throttle and the stall, of those that hold. */
  private arm(now: number): void {
    let at = Number.POSITIVE_INFINITY
    if (this.head !== null && this.pacerNextAt > now) at = this.pacerNextAt
    const throttleEnd = this.lastAskAt + WIRE_PIECES_ACK_GAP_MS
    // A probe that drained waits for the throttle too.
    if (this.owed !== null || (this.refreshing && this.head !== null && throttleEnd > now))
      at = Math.min(at, throttleEnd)
    const stallAt = this.clock.stallAt()
    if (stallAt > now) at = Math.min(at, stallAt)
    if (at === this.timerAt) return
    if (this.timer !== null) clearTimeout(this.timer)
    this.timer = null
    this.timerAt = at
    if (at === Number.POSITIVE_INFINITY) return
    this.timer = unrefTimer(setTimeout(this.fire, Math.max(1, at - now)))
  }

  private readonly fire = (): void => {
    this.timer = null
    this.timerAt = Number.POSITIVE_INFINITY
    const now = performance.now()
    if (now >= this.clock.stallAt()) {
      for (let stream = this.head; stream !== null; stream = stream.next) stream.fellBehind()
    }
    if (this.owed !== null && now - this.lastAskAt >= WIRE_PIECES_ACK_GAP_MS) this.payOwedAsk(this.owed, now)
    this.turn()
    this.arm(now)
  }

  /** The wire is gone: its timer stops, and its streams wait for the next wire's carrier. */
  close(): void {
    this.closed = true
    if (this.timer !== null) clearTimeout(this.timer)
    this.timer = null
    for (let stream = this.head; stream !== null; stream = this.head) this.leave(stream)
    this.reserved.clear()
  }

  private link(stream: LossyStream): void {
    stream.prev = this.tail
    stream.next = null
    if (this.tail === null) this.head = stream
    else this.tail.next = stream
    this.tail = stream
    this.linked++
  }

  private isLinked(stream: LossyStream): boolean {
    return stream.prev !== null || stream.next !== null || this.head === stream
  }
}
