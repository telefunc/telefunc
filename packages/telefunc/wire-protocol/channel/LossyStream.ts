export { LossyStream }
export type { LossyStreamHost }

import { LOSSY_CONFIRM_SLACK_MS } from '../constants.js'
import type { LossyCarrier } from '../flowControl/LossyCarrier.js'
import { Fifo } from '../../utils/Fifo.js'

/** What a channel gives the stream of its lossy sends on a wire with a carrier. `U` is one send. */
interface LossyStreamHost<U> {
  /** Commits `unit`: it takes its seq and credit, joins the replay and goes to the wire. */
  hand(unit: U): void
  /** `unit` waits in the mailbox: what it holds for its page, until `letGo`. */
  hold(unit: U): void
  letGo(unit: U): void
  /** The bytes `unit` puts on the wire. */
  bytes(unit: U): number
  /** Its page granted no more credit for what it sends. */
  outOfCredit(): boolean
  /** An older frame of the channel still waits on the wire: a value granted now would wait behind it. */
  waitsOnWire(): boolean
  /** The lane its frames wait in on the wire's sender, which an ask follows. */
  readonly lane: number
}

type Mailed<U> = { unit: U; kept: boolean; at: number }

/** A channel's lossy sends on one wire, kept in a mailbox until its carrier grants them. A stream that keeps up sends
 *  every value in order. One whose page fell behind skips: its mailbox keeps only the newest value, which goes at the next
 *  grant. A value is committed only when it goes, so until then a newer one can take its place. */
class LossyStream<U = unknown> {
  /** Its neighbors in its carrier's rotation, null at an end or out of it. */
  prev: LossyStream | null = null
  next: LossyStream | null = null
  private carrier: LossyCarrier | null
  private readonly host: LossyStreamHost<U>
  /** Its values, oldest first, whether each is kept (held for its page, its bytes its own), and when each was sent. */
  private readonly mailbox = new Fifo<Mailed<U>>()
  private mailboxBytes = 0
  private skipping = false
  /** When a newer value last took the place of one in the mailbox. */
  private replacedAt = Number.NEGATIVE_INFINITY

  constructor(host: LossyStreamHost<U>, carrier: LossyCarrier) {
    this.host = host
    this.carrier = carrier
  }

  /** The bytes its mailbox holds. */
  get waitingBytes(): number {
    return this.mailboxBytes
  }

  /** The newest value, while it waits in the mailbox. */
  get held(): U | null {
    return this.mailbox.last?.unit ?? null
  }

  /** The values waiting go, as a newer one takes their place. */
  letWaitingGo(): void {
    this.replaceWaiting()
  }

  /** Whether a send made now takes the place of the value waiting. */
  replaces(): boolean {
    return this.skipping
  }

  hasValue(): boolean {
    return this.mailbox.length > 0
  }

  /** Whether its next value may go now: its page has credit for it, and nothing of its channel waits ahead of it. */
  canGo(): boolean {
    return !this.host.outOfCredit() && !this.host.waitsOnWire()
  }

  nextBytes(): number {
    const value = this.mailbox.peek()
    return value === undefined ? 0 : this.host.bytes(value.unit)
  }

  /** Puts `unit` in the mailbox, in place of the one waiting if it skips, and lets its carrier grant it. */
  send(unit: U): void {
    if (this.skipping) this.replaceWaiting()
    else if (this.mailbox.length > 0 && this.fallsBehind()) {
      this.skipping = true
      this.replaceWaiting()
    }
    const value = { unit, kept: false, at: performance.now() }
    this.mailbox.push(value)
    this.mailboxBytes += this.host.bytes(unit)
    this.carrier?.ready(this)
    // One its carrier didn't grant at once waits: it keeps it.
    if (this.mailbox.last === value) {
      this.host.hold(unit)
      value.kept = true
    }
  }

  /** Grants its next value: it is committed. Returns the lane an ask follows. */
  grant(): number {
    if (!this.skipping && this.mailbox.length > 1 && this.fallsBehind()) this.fellBehind()
    const value = this.mailbox.shift()
    if (value !== undefined) this.commit(value)
    if (this.mailbox.length === 0 && this.skipping && this.keepsUp()) this.skipping = false
    return this.host.lane
  }

  /** Its carrier stopped hearing from its page: it skips from now, holding only the newest value. */
  fellBehind(): void {
    if (this.skipping || this.mailbox.length <= 1) return
    this.skipping = true
    const newest = this.mailbox.pop()
    this.replaceWaiting()
    if (newest !== undefined) {
      this.mailbox.push(newest)
      this.mailboxBytes += this.host.bytes(newest.unit)
    }
  }

  /** Its page granted more credit, or its channel's older frames left the wire: its next value may go. */
  mayGo(): void {
    if (this.mailbox.length > 0) this.carrier?.ready(this)
  }

  /** Commits every value it holds, oldest first: a reliable send of the channel follows them. */
  flush(): void {
    for (let value = this.mailbox.shift(); value !== undefined; value = this.mailbox.shift()) this.commit(value)
    this.carrier?.leave(this)
  }

  /** Its values go, uncommitted. */
  dispose(): void {
    this.replaceWaiting()
    this.carrier?.leave(this)
  }

  /** The wire it went on is gone: its values wait for the next one's carrier. */
  detach(): void {
    this.carrier?.leave(this)
    this.carrier = null
  }

  private commit({ unit, kept }: Mailed<U>): void {
    this.mailboxBytes -= this.host.bytes(unit)
    this.host.hand(unit)
    if (kept) this.host.letGo(unit)
  }

  private replaceWaiting(): void {
    if (this.mailbox.length > 0) this.replacedAt = performance.now()
    for (let value = this.mailbox.shift(); value !== undefined; value = this.mailbox.shift()) {
      if (value.kept) this.host.letGo(value.unit)
    }
    this.mailboxBytes = 0
  }

  /** Its mailbox holds more than the streams sharing the wire drain within the slack, while its page fell behind; or
   *  more than they drain within a round trip, a receipt's batching and the slack, while its oldest value waited a round
   *  trip and the slack. */
  private fallsBehind(): boolean {
    const carrier = this.carrier
    if (carrier === null) return false
    const now = performance.now()
    const rate = carrier.clock.paceRate(now)
    if (rate === 0) return false
    const drainMs = (this.mailboxBytes * Math.max(1, carrier.streams)) / rate
    if (carrier.behind(now)) return drainMs > LOSSY_CONFIRM_SLACK_MS
    const { baseRtt } = carrier.clock
    const oldest = this.mailbox.peek()
    return (
      oldest !== undefined &&
      drainMs > baseRtt + carrier.ackGapMs + LOSSY_CONFIRM_SLACK_MS &&
      now - oldest.at > baseRtt + LOSSY_CONFIRM_SLACK_MS
    )
  }

  /** Nothing took the place of another value for a round trip and the slack: its page keeps up again. */
  private keepsUp(): boolean {
    const baseRtt = this.carrier?.clock.baseRtt ?? 0
    return performance.now() - this.replacedAt > baseRtt + LOSSY_CONFIRM_SLACK_MS
  }
}
