export { ReceiveCredit }

import type { CreditOwner, Urgency } from './credit.js'
import type { SelfTime } from './SelfTime.js'
import {
  CREDIT_MSG_WINDOW_INITIAL,
  CREDIT_MSG_WINDOW_MAX,
  CREDIT_WINDOW_INITIAL_BYTES,
  CREDIT_WINDOW_INITIAL_BYTES_BATCH,
  CREDIT_WINDOW_MAX_BYTES,
  FC_SELF_UTIL_THRESHOLD,
} from '../constants.js'

type ReceiveCreditOptions = {
  owner: CreditOwner
  selfTime: SelfTime
}

/** A demand's axes: the sender's bytes, and its messages. */
const BYTES_AXIS = 1
const MESSAGES_AXIS = 2

/** What a channel lets its peer send: the byte and message windows it grants as cumulative limits, in the grant rows
 *  of its wire's RECEIPTs. A window doubles when its sender says the window held it back, and this side read two
 *  thirds of it within the sender's base round trip: the window is then what limits the channel, not the path. */
class ReceiveCredit {
  private readonly owner: CreditOwner
  private readonly selfTime: SelfTime
  private byteWindowNow: number = CREDIT_WINDOW_INITIAL_BYTES
  private msgWindowNow: number = CREDIT_MSG_WINDOW_INITIAL
  /** The largest the byte window gets (see `capWindow`). */
  private byteWindowCap: number = CREDIT_WINDOW_MAX_BYTES
  /** The byte window `useBatchTransportInitial` replaced, until it grows or the raise is undone; 0 otherwise. */
  private byteWindowBeforeRaise = 0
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
  /** What had been consumed when the last urgent limit went out. */
  private urgentBytes = 0
  private urgentMessages = 0
  /** Bytes of the frames credit doesn't count that arrived since the limits last went out. */
  private uncountedBytes = 0
  /** Where the arrivals and what was consumed stood at the last demand or attach, and when. */
  private sample = { at: 0, bytes: 0, messages: 0, consumedBytes: 0, consumedMessages: 0 }
  /** A frame arrived since the limits last went out, which acknowledges what arrived. */
  private arrived = false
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
    this.byteWindowCap = Math.min(CREDIT_WINDOW_MAX_BYTES, window)
    this.byteWindowNow = Math.min(this.byteWindowNow, this.byteWindowCap)
  }

  /** Counts a frame that arrived. */
  onReceived(bytes: number): void {
    this.arrived = true
    this.receivedBytes += bytes
    this.receivedMessages++
  }

  /** Counts a frame of `bytes` as consumed: its listeners are done with it, or it was dropped. */
  onConsumed(bytes: number): void {
    this.consume(bytes, 1)
  }

  /** A frame credit doesn't count, an ack request or its answer, arrived; a grant acknowledges it. */
  onReceivedUncounted(bytes: number): void {
    this.arrived = true
    this.uncountedBytes += bytes
    if (this.uncountedBytes >= this.byteWindow >> 2) this.advertise('acknowledgement')
  }

  /** At each heartbeat: a grant for what arrived since the last, which the sender's replay frees, and for a grant
   *  withheld, which looks again. */
  acknowledge(): void {
    if (this.withheld) this.advertise('flow-control')
    else if (this.arrived) this.advertise('acknowledgement')
  }

  /** This side answered the newest frame that arrived, so no grant is owed for what arrived. */
  answered(): void {
    this.uncountedBytes = 0
    this.arrived = false
  }

  /** The sender's credit ran out on `axes` (see `BYTES_AXIS`), on a path of `baseRtt` ms (`Infinity`: unmeasured). A
   *  window it read two thirds of within that round trip doubles; with no round trip, one it consumed two thirds of
   *  since the last demand. */
  onDemand(axes: number, baseRtt: number): void {
    if (this.selfTime.utilisation() > FC_SELF_UTIL_THRESHOLD || this.owner.holdsEnough?.()) return
    const now = performance.now()
    const { sample } = this
    const measured = Number.isFinite(baseRtt) && now - sample.at <= 2 * baseRtt
    const bytes = measured ? this.receivedBytes - sample.bytes : this.consumedBytes - sample.consumedBytes
    const messages = measured
      ? this.receivedMessages - sample.messages
      : this.consumedMessages - sample.consumedMessages
    let grew = false
    if (axes & BYTES_AXIS && this.byteWindowNow < this.byteWindowCap && bytes * 3 >= this.byteWindowNow * 2) {
      this.byteWindowNow = Math.min(this.byteWindowCap, this.byteWindowNow * 2)
      this.byteWindowBeforeRaise = 0
      grew = true
    }
    if (axes & MESSAGES_AXIS && this.msgWindowNow < CREDIT_MSG_WINDOW_MAX && messages * 3 >= this.msgWindowNow * 2) {
      this.msgWindowNow = Math.min(CREDIT_MSG_WINDOW_MAX, this.msgWindowNow * 2)
      grew = true
    }
    this.takeSample(now)
    if (grew) this.advertise('urgent-flow-control')
  }

  /** Attach on another wire than the last, or the first: the limits go out again, which repairs what the prior lost. */
  attach(): void {
    this.takeSample(performance.now())
    if (!this.wired) {
      this.wired = true
      if (this.arrived || this.consumedBytes + this.byteWindow > this.grantedBytes) this.advertise('flow-control')
      return
    }
    this.advertise('flow-control')
  }

  /** The largest byte window its peer's replay allows, advertised with the next limit. */
  widenByteWindow(): void {
    this.widened = true
  }

  /** A publish arrived, which takes no message credit. */
  onPublishArrived(): void {
    this.arrived = true
  }

  /** A publish of `bytes` was consumed, which takes no message credit. */
  onPublishConsumed(bytes: number): void {
    this.consume(bytes, 0)
  }

  /** Raises the window to the batch-POST initial window and advertises it; never lowers it. */
  useBatchTransportInitial(): void {
    const window = Math.min(this.byteWindowCap, CREDIT_WINDOW_INITIAL_BYTES_BATCH)
    if (window <= this.byteWindowNow) return
    if (this.byteWindowBeforeRaise === 0) this.byteWindowBeforeRaise = this.byteWindowNow
    this.byteWindowNow = window
    this.advertise('flow-control')
  }

  /** Back to the window before `useBatchTransportInitial`, where it didn't grow since. */
  undoBatchTransportInitial(): void {
    if (this.byteWindowBeforeRaise === 0) return
    this.byteWindowNow = Math.min(this.byteWindowCap, this.byteWindowBeforeRaise)
    this.byteWindowBeforeRaise = 0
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
    this.uncountedBytes = 0
    this.arrived = false
    return { byteLimit: this.grantedBytes >>> 0, msgLimit: this.grantedMessages >>> 0 }
  }

  private takeSample(at: number): void {
    const { receivedBytes, receivedMessages, consumedBytes, consumedMessages } = this
    this.sample = { at, bytes: receivedBytes, messages: receivedMessages, consumedBytes, consumedMessages }
  }

  private consume(bytes: number, messages: number): void {
    this.consumedBytes += bytes
    this.consumedMessages += messages
    // Until growth is advertised, refresh within the window the sender has.
    const byteWindow = Math.min(this.byteWindowNow, this.grantedBytes - this.advertisedBytes)
    const refreshes =
      this.consumedBytes - this.advertisedBytes >= byteWindow >> 2 ||
      this.consumedMessages - this.advertisedMessages >= this.msgWindowNow >> 2
    if (refreshes) this.advertise('flow-control')
  }

  /** The channel owes its grant. One for consumption goes urgently once half a window was consumed since the last
   *  urgent one, as the sender may have run out; an `acknowledgement` rides. */
  private advertise(urgency: Urgency): void {
    if (!this.fitted) return
    const halfBytes = (this.consumedBytes - this.urgentBytes) * 2 > this.byteWindow
    const halfMessages = (this.consumedMessages - this.urgentMessages) * 2 > this.msgWindowNow
    if (urgency === 'flow-control' && (halfBytes || halfMessages)) {
      this.urgentBytes = this.consumedBytes
      this.urgentMessages = this.consumedMessages
      urgency = 'urgent-flow-control'
    }
    this.owner.grant(urgency)
  }
}
