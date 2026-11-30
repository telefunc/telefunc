export { LossyCarrier }
export type { LossyPath }

import { LOSSY_QUIET_BYTES, LOSSY_RTT_WINDOW_MS, LOSSY_WINDOW_GAIN, WIRE_PIECES_ACK_GAP_MS } from '../constants.js'
import { HEADER } from '../wire/header.js'
import type { Receipt } from '../wire/frame.js'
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
  /** Sends a RECEIPT_REQ behind every frame lane `lane` has waiting, or with `null`, ahead of what waits. */
  ask(lane: number | null): void
  /** The most bytes a value granted now may have: a path that batches its frames takes them only into the batch it
   *  builds, as far as that has room. */
  grantRoom(): number
  /** A value waits for room: a path that batches its frames builds its next batch by its deadline. */
  roomWanted(): void
  /** Whether its link idles between batches, of the frames it builds or of what its window lets go before a receipt,
   *  given whether the window drained before the last receipt came. */
  idlesBetweenBatches(drained: boolean): boolean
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
  readonly clock: LinkClock
  private readonly path: LossyPath
  /** The streams with a value ready to go, in turn: an intrusive list through each stream's `prev` and `next`. */
  head: LossyStream | null = null
  private tail: LossyStream | null = null
  private linked = 0
  /** The asks given to the sender and not yet handed to the socket, oldest first: whether each is a probe. */
  private readonly reserved = new Fifo<boolean>()
  private lastAskAt = Number.NEGATIVE_INFINITY
  /** An ask was due when the throttle refused it, and the lane it follows: it goes at the throttle's end. */
  private askOwed = false
  private owedLane: number | null = null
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
  private timer: ReturnType<typeof setTimeout> | null = null
  private timerAt = Number.POSITIVE_INFINITY
  private closed = false

  constructor(path: LossyPath) {
    this.path = path
    this.clock = new LinkClock((baseRtt) => path.ackGapMs(baseRtt))
  }

  /** The streams in its rotation. */
  get streams(): number {
    return this.linked
  }

  /** The longest from one receipt leaving its receiver to the next. */
  get ackGapMs(): number {
    return this.clock.ackGap
  }

  /** Whether what waits, waits for its path's next batch, not for its link. */
  get waitsForBatch(): boolean {
    return this.clock.idling
  }

  /** Whether its receiver showed a queue past what a page that keeps up waits, or stopped answering. */
  behind(now: number): boolean {
    return this.clock.overloaded || now >= this.clock.stallAt()
  }

  /** `stream` has a value it may send: it joins the rotation, and takes its turn. */
  ready(stream: LossyStream): void {
    if (this.closed) return
    if (!isLinked(this, stream)) this.link(stream)
    this.turn()
  }

  /** `stream` leaves the rotation. */
  leave(stream: LossyStream): void {
    if (!isLinked(this, stream)) return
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
          const bytes = stream.nextBytes()
          if (!this.admits(bytes, now)) return this.refused(now)
          if (bytes > this.path.grantRoom()) return this.waitForBatch()
          this.grant(stream, bytes, now)
          granted = true
        }
        stream = next
      }
    }
  }

  /** The window refused a value: it asks alone, so that a receipt comes to free the room. */
  private refused(now: number): void {
    this.holdBack()
    this.askAlone(now)
  }

  /** A value waits for its path's next batch. */
  private waitForBatch(): void {
    this.holdBack()
    this.path.roomWanted()
  }

  /** A value waits: the link idling meanwhile is the carrier's. */
  private holdBack(): void {
    // Draining for a probe, it sends only asks: no rate spans that.
    if (this.refreshing) this.clock.busyFrom = this.path.transmittedBytes + this.path.reservedBytes
    else this.heldBack = true
  }

  /** Grants `stream`'s next value, of `bytes`, and sends it to the back. */
  private grant(stream: LossyStream, bytes: number, now: number): void {
    const committed = this.path.transmittedBytes + this.path.reservedBytes
    // With at most control frames in flight, the link was idle: no rate spans that, unless values were held back for a
    // link that idles between batches, whose rate measures the batching.
    const batched = this.heldBack && this.clock.idling
    if (!batched && committed - this.clock.frontier <= LOSSY_QUIET_BYTES) this.clock.busyFrom = committed
    this.heldBack = false
    const probe = this.probes(now)
    if (probe) this.refreshing = false
    const lane = stream.grant()
    this.leave(stream)
    if (stream.hasValue()) this.link(stream)
    const rate = this.clock.paceRate(now)
    // A link that idles between batches takes each batch at once: the pacer has nothing to spread.
    if (rate > 0 && !this.clock.idling)
      this.pacerNextAt = Math.max(this.pacerNextAt, now) + bytes / (LOSSY_WINDOW_GAIN * rate)
    this.askBehind(lane, probe, now)
  }

  /** Whether a stream has a value the window admits now. */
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
    this.askOwed = false
    this.owedLane = null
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
    if (!probe && now - this.lastAskAt < WIRE_PIECES_ACK_GAP_MS) return this.owe(lane)
    this.sendAsk(lane, probe, now)
  }

  /** A refused value asks alone, so that a receipt comes to free the room. Past a batched path's outstanding ask it
   *  asks again, since its receiver answers only the asks it holds when its batch goes, until the receiver stalls. */
  private askAlone(now: number): void {
    if (this.reserved.length > 0 || this.flight() === 0) return
    if (this.clock.asking && (this.ackGapMs <= WIRE_PIECES_ACK_GAP_MS || !this.mayAskAgain(now))) return
    if (now - this.lastAskAt < WIRE_PIECES_ACK_GAP_MS) return this.owe(null)
    this.sendAsk(null, false, now)
  }

  private mayAskAgain(now: number): boolean {
    return !this.clock.probeOutstanding && now < this.clock.stallAt()
  }

  private owe(lane: number | null): void {
    this.askOwed = true
    if (lane !== null) this.owedLane = lane
  }

  /** The ask the throttle held back goes once it ends, unless nothing is left to cover or the receiver stalled. */
  private payOwedAsk(now: number): void {
    if (now - this.lastAskAt < WIRE_PIECES_ACK_GAP_MS) return
    const lane = this.owedLane
    this.askOwed = false
    this.owedLane = null
    if (this.flight() + this.path.reservedBytes > 0 && this.mayAskAgain(now)) this.askBehind(lane, false, now)
  }

  private sendAsk(lane: number | null, probe: boolean, now: number): void {
    this.askOwed = false
    this.owedLane = null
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

  /** Takes a RECEIPT that arrived at `now`; false where it says more arrived than was sent. */
  receipt(receipt: Receipt, now: number): boolean {
    if (!this.active) return true
    if (!this.clock.receipt(receipt, this.path.transmittedBytes, now)) return false
    const quiet = this.flight() <= LOSSY_QUIET_BYTES
    // With nothing ready and at most control frames in flight, the link is idle until the next grant: no rate spans that.
    if (this.head === null && quiet) this.clock.busyFrom = this.path.transmittedBytes
    this.clock.idling = this.path.idlesBetweenBatches(this.heldBack && quiet)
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
    if (this.askOwed || (this.refreshing && this.head !== null && throttleEnd > now)) at = Math.min(at, throttleEnd)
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
    if (now >= this.clock.stallAt()) for (let s = this.head; s !== null; s = s.next) s.fellBehind()
    if (this.askOwed) this.payOwedAsk(now)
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
}

function isLinked(carrier: LossyCarrier, stream: LossyStream): boolean {
  return stream.prev !== null || stream.next !== null || carrier.head === stream
}
