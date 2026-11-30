export { LossyStream }
export type { LossyStreamHost }

import type { LossyCarrier } from '../flowControl/LossyCarrier.js'
import { Fifo } from '../../utils/Fifo.js'
import { assert } from '../../utils/assert.js'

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
}

type Mailed<U> = { unit: U; kept: boolean; at: number }

/** A channel's lossy sends on one wire, kept in a mailbox until its carrier grants them. A stream that keeps up sends
 *  every value in order. One whose page fell behind, or granted it no more credit, skips: its mailbox keeps only the
 *  newest value, which goes at the next grant. A value is committed only when it goes, so until then a newer one can
 *  take its place. */
class LossyStream<U = unknown> {
  /** Its neighbors in its carrier's rotation, null at an end or out of it. */
  prev: LossyStream | null = null
  next: LossyStream | null = null
  readonly carrier: LossyCarrier
  /** The lane its frames wait in on the wire's sender, which an ask follows. */
  readonly lane: number
  private readonly host: LossyStreamHost<U>
  /** Its values, oldest first, whether each is kept (held for its page, its bytes its own), and when each was sent. */
  private readonly mailbox = new Fifo<Mailed<U>>()
  private mailboxBytes = 0
  private skipping = false
  /** When a newer value last took the place of one in the mailbox. */
  private replacedAt = Number.NEGATIVE_INFINITY

  constructor({ host, carrier, lane }: { host: LossyStreamHost<U>; carrier: LossyCarrier; lane: number }) {
    this.host = host
    this.carrier = carrier
    this.lane = lane
  }

  /** The bytes its mailbox holds. */
  get waitingBytes(): number {
    return this.mailboxBytes
  }

  /** The newest value, while it waits in the mailbox. */
  get held(): U | null {
    return this.mailbox.last?.unit ?? null
  }

  /** Whether a send made now takes the place of the values waiting: its page fell behind, or has no credit for it. */
  replaces(): boolean {
    return this.skipping || this.host.outOfCredit()
  }

  hasValue(): boolean {
    return this.mailbox.length > 0
  }

  /** Whether its next value may go now: its page has credit for it, and nothing of its channel waits ahead of it. */
  canGo(): boolean {
    return !this.host.outOfCredit() && !this.host.waitsOnWire()
  }

  /** The bytes of the value its next grant commits, as the mailbox holds it now. */
  nextBytes(): number {
    const value = this.mailbox.peek()
    return value === undefined ? 0 : this.host.bytes(value.unit)
  }

  /** Settles which value its next grant commits, the newest alone once its page fell behind, and returns its bytes. */
  choose(now: number): number {
    if (!this.skipping && this.mailbox.length > 1 && this.fallsBehind(now)) this.fellBehind()
    return this.nextBytes()
  }

  /** Puts `unit` in the mailbox, in place of the values waiting if it replaces them, and lets its carrier grant it. */
  send(unit: U): void {
    if (this.replaces()) this.letWaitingGo()
    else if (this.mailbox.length > 0 && this.fallsBehind(performance.now())) {
      this.skipping = true
      this.letWaitingGo()
    }
    const value = { unit, kept: false, at: performance.now() }
    this.mailbox.push(value)
    this.mailboxBytes += this.host.bytes(unit)
    this.carrier.ready(this)
    // One its carrier didn't grant at once waits: it keeps it.
    if (this.mailbox.last === value) {
      this.host.hold(unit)
      value.kept = true
    }
  }

  /** Grants the value `choose` settled: it is committed. */
  grant(): void {
    const value = this.mailbox.shift()
    assert(value !== undefined)
    this.commit(value)
    if (this.mailbox.length === 0 && this.skipping && this.carrier.keepsUpSince(this.replacedAt, performance.now()))
      this.skipping = false
  }

  /** Its carrier stopped hearing from its page: it skips from now, holding only the newest value. */
  fellBehind(): void {
    if (this.skipping || this.mailbox.length <= 1) return
    this.skipping = true
    const newest = this.mailbox.pop()
    assert(newest !== undefined)
    this.letWaitingGo()
    this.mailbox.push(newest)
    this.mailboxBytes += this.host.bytes(newest.unit)
  }

  /** Its page granted more credit, or its channel's older frames left the wire: its next value may go. */
  mayGo(): void {
    if (this.mailbox.length > 0) this.carrier.ready(this)
  }

  /** Commits every value it holds, oldest first: a reliable send of the channel follows them. */
  flush(): void {
    for (let value = this.mailbox.shift(); value !== undefined; value = this.mailbox.shift()) this.commit(value)
    this.carrier.leave(this)
  }

  /** Its values go, uncommitted. */
  dispose(): void {
    this.letWaitingGo()
    this.carrier.leave(this)
  }

  private commit({ unit, kept }: Mailed<U>): void {
    this.mailboxBytes -= this.host.bytes(unit)
    this.host.hand(unit)
    if (kept) this.host.letGo(unit)
  }

  /** Drops the values still in the mailbox. */
  letWaitingGo(): void {
    if (this.mailbox.length > 0) this.replacedAt = performance.now()
    for (let value = this.mailbox.shift(); value !== undefined; value = this.mailbox.shift()) {
      if (value.kept) this.host.letGo(value.unit)
    }
    this.mailboxBytes = 0
  }

  private fallsBehind(now: number): boolean {
    const oldest = this.mailbox.peek()
    assert(oldest !== undefined)
    return this.carrier.fallsBehind(this.mailboxBytes, oldest.at, now)
  }
}
