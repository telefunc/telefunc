export { LossyStream }
export type { LossyHost, LossyPath }

import { Fifo } from '../../utils/Fifo.js'

/** The wire a channel's lossy values go on, as its sender sees the path. */
interface LossyPath {
  /** Whether a value of `bytes` committed now goes on the wire at once: the path takes it, and none of the channel's
   *  waits. */
  takes(bytes: number): boolean
  /** Whether values of `bytes` waiting since `oldestAt` fall behind the path (`PathEstimate.fallsBehind`). */
  fallsBehind(bytes: number, oldestAt: number, now: number): boolean
  /** Asks for `wake` once the path may take more: one function per wire, which a closed wire never calls. */
  wakeOnRoom(wake: () => void): void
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
  /** The bytes `unit` holds. */
  bytes(unit: U): number
}

/** A channel's lossy sends, kept in a mailbox until the path has room for them. A page that keeps up gets every value
 *  in order, a healthy burst too. One whose path keeps values waiting past a round trip and its slack, or that granted
 *  no more credit, skips: the mailbox keeps only the newest value, which goes once the path takes it. A value is
 *  committed only as it goes, so until then a newer one can take its place; once its first bytes went, it goes whole. */
class LossyStream<U> {
  private readonly host: LossyHost<U>
  /** Its values, oldest first, and when each was sent. */
  private readonly mailbox = new Fifo<{ unit: U; at: number }>()
  /** The wire that wakes it, by its `wakeOnRoom`: one that closes never does, so the next wire is asked anew. */
  private wakingOn: LossyPath['wakeOnRoom'] | null = null

  constructor(host: LossyHost<U>) {
    this.host = host
  }

  /** The newest send, while it waits in the mailbox. */
  get held(): U | null {
    return this.mailbox.at(this.mailbox.length - 1)?.unit ?? null
  }

  /** The bytes the sends waiting in the mailbox hold. */
  get waitingBytes(): number {
    let bytes = 0
    for (const { unit } of this.mailbox) bytes += this.host.bytes(unit)
    return bytes
  }

  /** Whether a send made now takes the place of those waiting: its page is away, granted no more credit, or those
   *  waiting fall behind its path. */
  replaces(now = performance.now()): boolean {
    const path = this.host.path()
    if (path === null || this.host.outOfCredit()) return true
    const oldest = this.mailbox.peek()
    return oldest !== undefined && path.fallsBehind(this.waitingBytes, oldest.at, now)
  }

  /** With no wire, which only a subscriber's publishes meet, `unit` goes as the replay's newest. */
  send(unit: U): void {
    const now = performance.now()
    if (this.replaces(now)) this.letWaitingGo()
    if (this.host.path() === null) return this.host.hand(unit)
    this.host.hold(unit)
    this.mailbox.push({ unit, at: now })
    this.mayGo()
  }

  /** The path or the credit took more: what waits goes while the path takes it. */
  mayGo(): void {
    const path = this.host.path()
    for (let oldest = this.mailbox.peek(); oldest !== undefined && path !== null; oldest = this.mailbox.peek()) {
      if (this.host.outOfCredit() || !path.takes(this.host.bytes(oldest.unit))) break
      this.commitOldest()
    }
    if (this.mailbox.length === 0 || path === null || this.wakingOn === path.wakeOnRoom) return
    this.wakingOn = path.wakeOnRoom
    path.wakeOnRoom(this.wake)
  }

  private readonly wake = (): void => {
    this.wakingOn = null
    this.mayGo()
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
    for (let value = this.mailbox.shift(); value !== undefined; value = this.mailbox.shift())
      this.host.letGo(value.unit)
  }

  private commitOldest(): void {
    const value = this.mailbox.shift()
    if (value === undefined) return
    this.host.hand(value.unit)
    this.host.letGo(value.unit)
  }
}
