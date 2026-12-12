export { ReceiveCredit }

import { BYTES_AXIS, MESSAGES_AXIS, type CreditOwner, type Urgency } from './credit.js'
import type { SelfTime } from './SelfTime.js'
import {
  CREDIT_MSG_WINDOW_INITIAL,
  CREDIT_MSG_WINDOW_MAX,
  CREDIT_WINDOW_INITIAL_BYTES,
  CREDIT_WINDOW_MAX_BYTES,
  FC_SELF_UTIL_THRESHOLD,
} from '../constants.js'

type ReceiveCreditOptions = {
  owner: CreditOwner
  selfTime: SelfTime
}

/** What a channel lets its peer send: the byte and message windows it grants as cumulative limits, in the grant rows
 *  of its wire's RECEIPTs. A grant nobody asked for rides the next frame this side sends. One the sender would run out
 *  of bytes before goes as flow control, except on batch POSTs, whose hold the byte window covers. Once the sender says
 *  its credit ran out, or would run out of messages before a grant that rides reaches it, the window it ran out of
 *  grows to what this side consumes in three of the sender's rounds plus the wait of this side's grant (a ride for
 *  messages, the batch POSTs' hold for bytes), measured from the first frame after the channel was last quiet, and its
 *  grant goes at once. */
class ReceiveCredit {
  private readonly owner: CreditOwner
  private readonly selfTime: SelfTime
  private byteWindowNow: number = CREDIT_WINDOW_INITIAL_BYTES
  private msgWindowNow: number = CREDIT_MSG_WINDOW_INITIAL
  /** The largest the byte window gets (see `capWindow`). */
  private byteWindowCap: number = CREDIT_WINDOW_MAX_BYTES
  /** `capWindow` said what bounds the window. */
  private fitted = false
  // What arrived, what was consumed, and what had been consumed when each limit last went out.
  private consumedBytes = 0
  private consumedMessages = 0
  private advertisedBytes = 0
  private advertisedMessages = 0
  /** The limits this side granted, and what arrived against them. */
  private grantedBytes: number = CREDIT_WINDOW_INITIAL_BYTES
  private grantedMessages: number = CREDIT_MSG_WINDOW_INITIAL
  private receivedBytes = 0
  private receivedMessages = 0
  /** Bytes of the frames credit doesn't count that arrived since the limits last went out. */
  private uncountedBytes = 0
  /** What of the sampled frames was consumed, and when, as the first frame after a quiet spell arrived or the last
   *  sample ended (see `grow`); null while quiet, `paused` while frames that waited arrive at once (`pauseSampling`). */
  private sample: { at: number; bytes: number; messages: number } | 'paused' | null = null
  /** What was consumed of the frames that arrived while sampling wasn't paused: the rate the windows grow to. */
  private sampledBytes = 0
  private sampledMessages = 0
  /** The axes the sender said its credit ran out on, each till a grant past what it had then goes; 0 while it didn't. */
  private demanded = 0
  /** The limits granted when the sender last said so. */
  private asked = { bytes: 0, messages: 0 }
  /** In ms, the sender's round at its last demand (`Infinity`: unmeasured). */
  private senderRound = Number.POSITIVE_INFINITY
  /** A frame arrived since the limits last went out, which acknowledges what arrived. */
  private arrived = false
  /** A frame credit counts arrived since the last heartbeat. */
  private arrivedThisBeat = false
  /** The owner held enough when the limits last went out, so they granted nothing new. */
  private withheld = false
  /** It grants the largest byte window its peer's replay allows (see `widenByteWindow`). */
  private widened = false
  /** It attached on a wire. */
  private wired = false

  constructor({ owner, selfTime }: ReceiveCreditOptions) {
    this.owner = owner
    this.selfTime = selfTime
  }

  /** The byte window granted. */
  get byteWindow(): number {
    return this.widened ? this.byteWindowCap : this.byteWindowNow
  }

  get msgWindow(): number {
    return this.msgWindowNow
  }

  /** Keeps what it lets be in flight within what the server's `maxMemory` allows. */
  capWindow(window: number): void {
    this.fitted = true
    this.byteWindowCap = window
    this.byteWindowNow = Math.min(this.byteWindowNow, this.byteWindowCap)
    // Till its first grant goes or a frame arrives, the peer counts on the initial window, which it caps the same way.
    if (!this.wired && this.receivedBytes === 0) this.grantedBytes = Math.min(this.grantedBytes, window)
  }

  /** Counts a frame that arrived. Returns whether its consumption counts in the rate the windows grow to, which
   *  `onConsumed` takes. */
  onReceived(bytes: number): boolean {
    if (this.sample === null) this.takeSample(performance.now())
    this.arrived = true
    this.arrivedThisBeat = true
    this.receivedBytes += bytes
    this.receivedMessages++
    return this.sample !== 'paused'
  }

  /** Counts a frame of `bytes` as consumed: its listeners are done with it, or it was dropped. `sampled`: what
   *  `onReceived` returned for it. */
  onConsumed(bytes: number, sampled = true): void {
    this.consume(bytes, 1, sampled)
  }

  /** A frame credit doesn't count, an ack request or its answer, arrived; a grant acknowledges it. */
  onReceivedUncounted(bytes: number): void {
    this.arrived = true
    this.uncountedBytes += bytes
    if (this.uncountedBytes >= this.byteWindow >> 2) this.advertise('acknowledgement')
  }

  /** At each heartbeat: a grant for what arrived since the last, which the sender's replay frees, and for a grant
   *  withheld, which looks again. A heartbeat that nothing arrived in ends the sample once every frame that arrived was
   *  consumed: the next frame starts one. */
  acknowledge(): void {
    if (this.withheld) this.advertise('flow-control')
    else if (this.arrived) this.advertise('acknowledgement')
    if (!this.arrivedThisBeat && this.receivedMessages === this.consumedMessages && this.sample !== 'paused')
      this.sample = null
    this.arrivedThisBeat = false
  }

  /** This side answered the newest frame that arrived, so no grant is owed for what arrived. */
  answered(): void {
    this.uncountedBytes = 0
    this.arrived = false
  }

  /** The sender's credit ran out on `axes` (see `BYTES_AXIS`), in rounds of `round` ms (`Infinity`: unmeasured): the
   *  windows grow (`grow`), and a grant it lacks goes at once; else one goes as this side consumes. */
  onDemand(axes: number, round: number): void {
    this.demanded = axes
    this.asked = { bytes: this.grantedBytes, messages: this.grantedMessages }
    this.senderRound = round
    const grew = this.grow()
    // It sent all it was granted, so a grant past what arrived never reached it.
    const lacksBytes = (axes & BYTES_AXIS) !== 0 && this.grantedBytes > this.receivedBytes
    const lacksMessages = (axes & MESSAGES_AXIS) !== 0 && this.grantedMessages > this.receivedMessages
    if (grew || lacksBytes || lacksMessages) this.advertise('urgent-flow-control')
  }

  /** Attach on another wire than the last, or the first: the limits go out again, which repairs what the prior lost. */
  attach(): void {
    if (this.sample !== 'paused') this.sample = null
    if (!this.wired) {
      this.wired = true
      if (this.arrived || this.consumedBytes + this.byteWindow > this.grantedBytes) this.advertise('flow-control')
      return
    }
    this.advertise('flow-control')
  }

  /** Frames that waited arrive at once: they take credit, but the windows don't grow on them. */
  pauseSampling(): void {
    this.sample = 'paused'
  }

  /** Frames arrive as they come again: the next one starts a sample. */
  resumeSampling(): void {
    this.sample = null
  }

  /** The largest byte window its peer's replay allows, advertised with the next limit. */
  widenByteWindow(): void {
    this.widened = true
  }

  /** A publish arrived, which takes no message credit. */
  onPublishArrived(): void {
    if (this.sample === null) this.takeSample(performance.now())
    this.arrived = true
    this.arrivedThisBeat = true
  }

  /** A publish of `bytes` was consumed, which takes no message credit. Its listeners run as it arrives. */
  onPublishConsumed(bytes: number): void {
    this.consume(bytes, 0, this.sample !== 'paused')
  }

  /** The limits to grant now, as a grant row carries them (mod 2^32), counting them as advertised. */
  limits(): { byteLimit: number; msgLimit: number } {
    this.withheld = this.owner.holdsEnough?.() ?? false
    if (!this.withheld) {
      this.advertisedBytes = this.consumedBytes
      this.grantedBytes = Math.max(this.grantedBytes, this.consumedBytes + this.byteWindow)
    }
    this.advertisedMessages = this.consumedMessages
    this.grantedMessages = Math.max(this.grantedMessages, this.consumedMessages + this.msgWindowNow)
    // A demand may come ahead of the data it was granted: only a grant past it answers it.
    if (this.grantedBytes > this.asked.bytes) this.demanded &= ~BYTES_AXIS
    if (this.grantedMessages > this.asked.messages) this.demanded &= ~MESSAGES_AXIS
    this.uncountedBytes = 0
    this.arrived = false
    return { byteLimit: this.grantedBytes >>> 0, msgLimit: this.grantedMessages >>> 0 }
  }

  private takeSample(at: number): void {
    this.sample = { at, bytes: this.sampledBytes, messages: this.sampledMessages }
  }

  /** Grows each window the sender ran out of to what this side consumed since the sample in three rounds, each the
   *  sender's round at its demand plus the wait of this side's grant: a ride for messages, the batch POSTs' hold for
   *  bytes. With no such round, doubles a byte window it ran out of once two thirds of it were consumed. The
   *  other window grows with it where two messages show it runs out within a round; a byte window that grows takes the
   *  message window to the messages it holds at the sizes consumed. Never past half the event loop's time, nor while
   *  the owner holds enough. Returns whether a window grew. A growth starts the next sample, as does a message window's
   *  round past it once every frame that arrived was consumed: a quiet gap since never thins the rate, and a backlog
   *  keeps it. */
  private grow(): boolean {
    if (
      this.sample === null ||
      this.sample === 'paused' ||
      this.selfTime.utilisation() > FC_SELF_UTIL_THRESHOLD ||
      this.owner.holdsEnough?.()
    )
      return false
    const senderRound = Number.isFinite(this.senderRound) ? this.senderRound : 0
    // A byte window that covered a ride would hold seconds of a fast sender's data.
    const byteRound = senderRound + (this.owner.batchHoldMs?.() ?? 0)
    const round = senderRound + this.owner.rideMs()
    const now = performance.now()
    const elapsed = Math.max(1, now - this.sample.at)
    const messages = this.sampledMessages - this.sample.messages
    const grown = (window: number, cap: number, consumed: number, axis: number, round: number): number => {
      const ranOut = (this.demanded & axis) !== 0
      if (!ranOut && messages < 2) return window
      if (round === 0)
        return ranOut && axis === BYTES_AXIS && consumed * 3 >= window * 2 ? Math.min(cap, 2 * window) : window
      const ahead = Math.ceil((3 * consumed * round) / elapsed)
      if (ranOut) return Math.min(cap, Math.max(window, ahead))
      return ahead > 3 * window ? Math.min(cap, ahead) : window
    }
    const consumedBytes = this.sampledBytes - this.sample.bytes
    const bytes = grown(this.byteWindowNow, this.byteWindowCap, consumedBytes, BYTES_AXIS, byteRound)
    const grew = bytes > this.byteWindowNow && messages >= 2
    const held = grew ? Math.min(CREDIT_MSG_WINDOW_MAX, Math.ceil((bytes * messages) / consumedBytes)) : 0
    const msgs = Math.max(held, grown(this.msgWindowNow, CREDIT_MSG_WINDOW_MAX, messages, MESSAGES_AXIS, round))
    if (bytes === this.byteWindowNow && msgs === this.msgWindowNow) {
      if (round > 0 && elapsed >= round && this.consumedMessages === this.receivedMessages) this.takeSample(now)
      return false
    }
    this.byteWindowNow = bytes
    this.msgWindowNow = msgs
    this.takeSample(now)
    return true
  }

  private consume(bytes: number, messages: number, sampled: boolean): void {
    this.consumedBytes += bytes
    this.consumedMessages += messages
    if (sampled) {
      this.sampledBytes += bytes
      this.sampledMessages += messages
    }
    // Until growth is advertised, refresh within the window the sender has.
    const byteWindow = Math.min(this.byteWindowNow, this.grantedBytes - this.advertisedBytes)
    const refreshes =
      this.consumedBytes - this.advertisedBytes >= byteWindow >> 2 ||
      this.consumedMessages - this.advertisedMessages >= this.msgWindowNow >> 2
    if (refreshes) this.refresh()
  }

  /** A grant for what was consumed. One the sender demanded goes at once and grows the windows, as does one it would
   *  run out of messages before it rides. One it would run out of bytes before goes as flow control, or rides a batch
   *  POST, whose hold the byte window covers. Any other rides. */
  private refresh(): void {
    if (this.demanded === 0) {
      const short = this.shortBeforeRide()
      if ((short & MESSAGES_AXIS) === 0) {
        if ((short & BYTES_AXIS) !== 0 && (this.owner.batchHoldMs?.() ?? 0) === 0) return this.advertise('flow-control')
        return this.advertise('acknowledgement')
      }
      // As if the sender demanded messages: what was consumed goes at once, whether the windows grow or not.
      this.demanded = MESSAGES_AXIS
      this.asked = { bytes: this.grantedBytes, messages: this.grantedMessages }
    }
    this.grow()
    this.advertise('urgent-flow-control')
  }

  /** The axes on which the sender, at the rate consumed since the sample, runs out of what it was granted before a
   *  grant that rides reaches it. */
  private shortBeforeRide(): number {
    const { sample } = this
    if (sample === null || sample === 'paused') return 0
    const messages = this.sampledMessages - sample.messages
    if (messages < 2) return 0
    const elapsed = Math.max(1, performance.now() - sample.at)
    const ride = this.owner.rideMs()
    const bytes = this.sampledBytes - sample.bytes
    const short = (left: number, consumed: number) => left * elapsed < consumed * ride
    return (
      (short(this.grantedBytes - this.receivedBytes, bytes) ? BYTES_AXIS : 0) |
      (short(this.grantedMessages - this.receivedMessages, messages) ? MESSAGES_AXIS : 0)
    )
  }

  /** The channel owes its grant; an `acknowledgement` rides. */
  private advertise(urgency: Urgency): void {
    if (this.fitted) this.owner.grant(urgency)
  }
}
