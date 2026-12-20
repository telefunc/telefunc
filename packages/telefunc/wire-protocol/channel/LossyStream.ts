export { LossyStream, RoomWakes }
export type { LossyHost, LossyPath }

import { Fifo } from '../../utils/Fifo.js'
import { assert } from '../../utils/assert.js'
import { unrefTimer } from '../../utils/unrefTimer.js'

/** The wire a channel's lossy values go on, as its sender sees the path. */
interface LossyPath {
  /** Whether a value of `bytes` committed now goes on the wire at once: the path takes it, and none of the channel's
   *  waits. */
  takes(bytes: number): boolean
  /** Whether values of `bytes`, some waiting since `oldestAt`, fall behind the path (`PathEstimate.fallsBehind`). */
  fallsBehind(bytes: number, oldestAt: number, now: number): boolean
  /** Asks for `wake` once the path may take more, which says whether a value went: the wire calls it once however often
   *  it was asked, and a closed wire never does. */
  wakeOnRoom(wake: () => boolean): void
}

/** What a channel gives the stream of its lossy sends. `U` is one send: a broadcast's publish body, or a channel's own
 *  send. */
interface LossyHost<U> {
  /** The path to the page on the wire the page is attached on; null while it is away. */
  path(): LossyPath | null
  /** Commits `unit`: it takes its seq and credit, joins the replay and goes to the wire. */
  hand(unit: U): void
  /** `unit` waits in the mailbox: what it holds for its page, until `letGo`. */
  hold(unit: U): void
  letGo(unit: U): void
  /** Its committed sends that the socket has no byte of go, for a newer one to take their place. */
  dropReplaceable(): void
  /** Its page granted no more credit for what it sends. */
  outOfCredit(): boolean
  /** The bytes of `unit`'s frame, which its path carries. */
  bytes(unit: U): number
}

/** A channel's lossy sends, kept in a mailbox until the path has room for them. A page that keeps up gets every value
 *  in order, a healthy burst too: it empties the mailbox. One whose mailbox stays full past a round trip and its slack,
 *  however fast values go out of it, or that granted no more credit, skips: the mailbox keeps only the newest value,
 *  which goes once the path takes it. A value is committed only as it goes, so until then a newer one can take its
 *  place; once its first bytes went, it goes whole. */
class LossyStream<U> {
  private readonly host: LossyHost<U>
  /** Its values, oldest first, and their frames' bytes. */
  private readonly mailbox = new Fifo<{ unit: U; bytes: number }>()
  private mailboxBytes = 0
  /** Since when the mailbox has held a value without emptying; null while it is empty. */
  private busySince: number | null = null

  constructor(host: LossyHost<U>) {
    this.host = host
  }

  /** The newest send, while it waits in the mailbox. */
  get held(): U | null {
    return this.mailbox.at(this.mailbox.length - 1)?.unit ?? null
  }

  /** The frame bytes of the sends waiting in the mailbox. */
  get queuedBytes(): number {
    return this.mailboxBytes
  }

  /** How many sends wait in the mailbox. */
  get queuedCount(): number {
    return this.mailbox.length
  }

  /** Whether a send made now takes the place of those waiting: its page is away, granted no more credit, or those
   *  waiting fall behind its path, a backlog standing since the mailbox last emptied among them. */
  replaces(now = performance.now()): boolean {
    const path = this.host.path()
    if (path === null || this.host.outOfCredit()) return true
    return this.busySince !== null && path.fallsBehind(this.mailboxBytes, this.busySince, now)
  }

  /** With no path, while the page has no wire or its sends are held back, `unit` goes as the replay's newest. */
  send(unit: U): void {
    const now = performance.now()
    if (this.replaces(now)) this.letWaitingGo()
    if (this.host.path() === null) return this.host.hand(unit)
    this.host.hold(unit)
    const bytes = this.host.bytes(unit)
    this.mailbox.push({ unit, bytes })
    this.mailboxBytes += bytes
    this.busySince ??= now
    this.mayGo()
  }

  /** The path or the credit took more: what waits goes while the path takes it, all of it where the page left the path. */
  mayGo(): void {
    const path = this.host.path()
    if (path === null) return this.flush()
    for (let oldest = this.mailbox.peek(); oldest !== undefined; oldest = this.mailbox.peek()) {
      if (this.host.outOfCredit() || !path.takes(oldest.bytes)) break
      this.commitOldest()
    }
    if (this.mailbox.length > 0) path.wakeOnRoom(this.wake)
  }

  /** Its path took more: its oldest value goes where the path takes it, a value a turn, so that each stream waiting on
   *  the path gets its turn (`RoomWakes`), but those that waited past the path's round and slack go uncommitted, all
   *  but the newest, which takes their place. Returns whether one went. */
  private readonly wake = (): boolean => {
    const path = this.host.path()
    if (path === null) {
      this.flush()
      return false
    }
    if (this.busySince !== null && this.mailbox.length > 1 && path.fallsBehind(0, this.busySince, performance.now())) {
      while (this.mailbox.length > 1) this.letGoOldest()
    }
    const oldest = this.mailbox.peek()
    const goes = oldest !== undefined && !this.host.outOfCredit() && path.takes(oldest.bytes)
    if (goes) this.commitOldest()
    if (this.mailbox.length > 0) path.wakeOnRoom(this.wake)
    return goes
  }

  /** Commits every value it holds, oldest first: a reliable send of the channel follows them, or its wire goes. */
  flush(): void {
    while (this.mailbox.length > 0) this.commitOldest()
  }

  /** The sends a newer one takes the place of go: those committed the socket has no byte of, and those that wait. */
  letWaitingGo(): void {
    this.host.dropReplaceable()
    this.dispose()
  }

  /** Those that wait go, uncommitted. */
  dispose(): void {
    for (let unit = this.shift(); unit !== undefined; unit = this.shift()) this.host.letGo(unit)
  }

  private letGoOldest(): void {
    const unit = this.shift()
    assert(unit !== undefined)
    this.host.letGo(unit)
  }

  private commitOldest(): void {
    const unit = this.shift()
    assert(unit !== undefined)
    this.host.hand(unit)
    this.host.letGo(unit)
  }

  private shift(): U | undefined {
    const value = this.mailbox.shift()
    if (value === undefined) return undefined
    this.mailboxBytes -= value.bytes
    if (this.mailbox.length === 0) this.busySince = null
    return value.unit
  }
}

/** The lossy streams waiting for a wire's path to take more (`LossyPath.wakeOnRoom`): each is woken once, as the path
 *  took more or its lossy pace lets the next value go, however often it asked. */
class RoomWakes {
  /** In turn order; each says whether a value went (`LossyPath.wakeOnRoom`). */
  private readonly wakes = new Set<() => boolean | void>()
  /** Wakes them once the path's lossy pace lets the next go. */
  private paceTimer: ReturnType<typeof setTimeout> | null = null

  /** Wakes `wake` with the others, or once `paceMs` passed where more than 0. Returns whether it waited already. */
  add(wake: () => boolean | void, paceMs: number): boolean {
    if (this.wakes.has(wake)) return true
    this.wakes.add(wake)
    if (paceMs > 0 && this.paceTimer === null) this.paceTimer = unrefTimer(setTimeout(this.paceEnded, paceMs))
    return false
  }

  /** The path took more: those waiting take turns, a value each, till a round in which none went. One that took a
   *  value goes behind those that didn't, so that a stream with a standing backlog takes no other's turn. */
  wakeAll(): void {
    for (let went = true; went && this.wakes.size > 0; ) {
      const wakes = [...this.wakes]
      this.wakes.clear()
      const took = wakes.filter((wake) => wake() === true)
      for (const wake of took) if (this.wakes.delete(wake)) this.wakes.add(wake)
      went = took.length > 0
    }
  }

  /** None is woken any more. */
  clear(): void {
    this.wakes.clear()
    if (this.paceTimer !== null) clearTimeout(this.paceTimer)
    this.paceTimer = null
  }

  private readonly paceEnded = (): void => {
    this.paceTimer = null
    this.wakeAll()
  }
}
