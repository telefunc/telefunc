export { ServerReplay }

import { assert } from '../../../utils/assert.js'
import { channelMemory, type MemoryAccount, type PublishBody } from './channelMemory.js'
import { encode } from '../../wire/frame.js'
import { isClosingTag } from '../../wire/tags.js'
import { PublishQueue } from './PublishQueue.js'
import { SeqQueue } from '../SeqQueue.js'

/** When a channel's unconfirmed data was dated, at a loss of its page's wire. */
type Stall = { since: number }

/** What a channel sent and its page hasn't confirmed, for a reconnect to send again: its own frames, and its publishes,
 *  each a channel index and a reference to the body its subscribers share. Each queue is in seq order and loses entries only at
 *  its ends: acknowledged ones from the oldest, publishes skipped or past a gap from the newest. */
class ServerReplay {
  private readonly frames = new SeqQueue<Uint8Array<ArrayBuffer>>()
  private readonly publishes = new PublishQueue()
  private readonly account: MemoryAccount
  private issuedSeq = 0
  private pushedSeq = 0
  /** The seq of an end it sent without keeping it, `maxMemory` having no room for it; 0 once its page has it. */
  private unkeptEnd = 0
  private stallDate: Stall | null = null

  constructor(account: MemoryAccount) {
    this.account = account
  }

  /** The last seq handed out (see `nextSeq`). */
  get seq(): number {
    return this.issuedSeq
  }

  nextSeq(): number {
    return ++this.issuedSeq
  }

  push(seq: number, frame: Uint8Array<ArrayBuffer>): void {
    this.pushed(seq)
    const bytes = channelMemory.heldFrameBytes(frame.byteLength)
    // An end that doesn't fit goes unkept: a page that misses it gets a replay loss in its place (`lacksEndAfter`).
    const tag = frame[0]
    assert(tag !== undefined)
    if (isClosingTag(tag) && !channelMemory.hasRoomFor(bytes)) {
      this.unkeptEnd = seq
      return
    }
    this.frames.push(seq, frame)
    this.account.hold(bytes)
  }

  /** Whether a page that has every frame through `lastSeq` lacks an end it didn't keep. */
  lacksEndAfter(lastSeq: number): boolean {
    return this.unkeptEnd > lastSeq
  }

  pushPublish(seq: number, index: number, body: PublishBody): void {
    this.pushed(seq)
    this.publishes.push(seq, index, body)
    this.account.hold(body)
  }

  /** Since when its page hasn't confirmed what it holds, across the page's losses of its wire; null while the page
   *  confirms something of it after each. */
  get stall(): Stall | null {
    return this.stallDate
  }

  /** Whether it holds something its page hasn't confirmed. */
  get unconfirmed(): boolean {
    return this.frames.length > 0 || this.publishes.length > 0
  }

  /** Its page's wire went at `at`: what the page hasn't confirmed is dated from then, unless it is already. */
  dateStall(at: number): void {
    if (this.stallDate === null && this.unconfirmed) this.stallDate = { since: at }
  }

  /** The page has every frame through `lastSeq`, which a reconnect never asks for again: they go. */
  acknowledge(lastSeq: number): void {
    if (lastSeq >= this.unkeptEnd) this.unkeptEnd = 0
    const frames = this.frames.indexAfter(lastSeq)
    for (let i = 0; i < frames; i++) this.letFrameGo(this.frames.at(i))
    this.frames.dropOldest(frames)
    const publishes = this.publishes.indexAfter(lastSeq)
    if (frames > 0 || publishes > 0) this.stallDate = null
    for (let i = 0; i < publishes; i++) this.letPublishGo(this.publishes.bodyAt(i))
    this.publishes.dropOldest(publishes)
  }

  /** The frames after `afterSeq` in seq order, each publish's head and then its body. A channel's are all there, as
   *  nothing enters unadmitted and nothing leaves unacknowledged; what a public subscriber sheds its page sees in
   *  `info.seq`. */
  getAfter(afterSeq: number): Uint8Array<ArrayBuffer>[] {
    const out: Uint8Array<ArrayBuffer>[] = []
    let f = this.frames.indexAfter(afterSeq)
    let p = this.publishes.indexAfter(afterSeq)
    while (f < this.frames.length || p < this.publishes.length) {
      if (p >= this.publishes.length || (f < this.frames.length && this.frames.seqAt(f) < this.publishes.seqAt(p))) {
        out.push(this.frames.at(f++))
        continue
      }
      out.push(encode.publishTo(this.publishes.indexAt(p), this.publishes.seqAt(p)), this.publishes.bodyAt(p).frame)
      p++
    }
    return out
  }

  /** It holds nothing: its page confirmed all it sent, or what it didn't went unsent. */
  get isEmpty(): boolean {
    return this.frames.length === 0 && this.publishes.length === 0 && this.unkeptEnd === 0
  }

  /** Whether all it holds is frames `test` passes, no publish among them. */
  holdsOnly(test: (frame: Uint8Array<ArrayBuffer>) => boolean): boolean {
    if (this.publishes.length > 0) return false
    for (let i = 0; i < this.frames.length; i++) if (!test(this.frames.at(i))) return false
    return true
  }

  /** What its newest `count` publishes hold. */
  heldByNewestPublishes(count: number): number {
    let held = 0
    for (let i = Math.max(0, this.publishes.length - count); i < this.publishes.length; i++)
      held += this.publishes.bodyAt(i).heldBytes
    return held
  }

  /** How many of its newest `count` publishes came after its newest frame. A frame its page confirmed is gone, and so is
   *  every publish before it. */
  sinceFrame(count: number): number {
    const frame = this.frames.length > 0 ? this.frames.seqAt(this.frames.length - 1) : 0
    const publishes = this.publishes
    let since = 0
    while (since < count && since < publishes.length && publishes.seqAt(publishes.length - 1 - since) > frame) since++
    return since
  }

  /** Its newest `droppable` publishes go, for a newer one to take their place: the page's `info.seq` shows what it
   *  skipped. Receipts stay. Returns how many went, and their bodies' bytes. The older ones are on the wire, which a
   *  reconnect may have to send again. */
  dropNewestPublishes(droppable: number): { units: number; bytes: number } {
    const units = Math.min(this.publishes.length, droppable)
    let bytes = 0
    for (let i = 0; i < units; i++) {
      const body = this.publishes.pop()
      bytes += body.frame.byteLength
      this.letPublishGo(body)
    }
    return { units, bytes }
  }

  /** Of its newest `count` publishes, all but the newest go: the page's `info.seq` shows what it skipped. */
  dropBeforeNewestPublish(count: number): void {
    for (const body of this.publishes.dropBeforeNewest(count)) this.letPublishGo(body)
  }

  /** For a page that may miss none: where its account holds more than `toBytes`, and one of its newest `droppable`
   *  publishes waits (any at 0; above 0, where more than one waits), the oldest of them goes with every frame after it,
   *  receipts too, so nothing reaches the page past the gap. Returns how many publishes went. */
  dropFromGap(toBytes: number, droppable: number): number {
    const waiting = Math.min(this.publishes.length, droppable)
    const mayGo = toBytes === 0 ? waiting : waiting - 1
    if (mayGo <= 0 || this.account.heldBytes <= toBytes) return 0
    const gap = this.publishes.seqAt(this.publishes.length - waiting)
    while (this.frames.length > 0 && this.frames.seqAt(this.frames.length - 1) >= gap)
      this.letFrameGo(this.frames.pop())
    for (let i = 0; i < waiting; i++) this.letPublishGo(this.publishes.pop())
    return waiting
  }

  /** The body of the newest publish it holds. */
  newestPublish(): PublishBody | undefined {
    return this.publishes.length > 0 ? this.publishes.bodyAt(this.publishes.length - 1) : undefined
  }

  dispose(): void {
    this.stallDate = null
    while (this.frames.length > 0) this.letFrameGo(this.frames.pop())
    while (this.publishes.length > 0) this.letPublishGo(this.publishes.pop())
  }

  private pushed(seq: number): void {
    assert(seq <= this.issuedSeq && seq >= this.pushedSeq)
    this.pushedSeq = seq
  }

  private letFrameGo(frame: Uint8Array<ArrayBuffer>): void {
    this.account.letGo(channelMemory.heldFrameBytes(frame.byteLength))
  }

  private letPublishGo(body: PublishBody): void {
    this.account.letGo(body)
  }
}
