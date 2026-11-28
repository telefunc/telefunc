export { IndexedPeer, ServerReplay }
export type { PeerSender }

import { assert } from '../../../utils/assert.js'
import { channelMemory, type MemoryAccount, PublishBody } from './channelMemory.js'
import { HELD_SEND_OVERHEAD_BYTES } from '../../constants.js'
import { ACK_STATUS, encode, type AckResultStatus, type SequencedEncoder } from '../../wire/frame.js'
import { isClosingTag } from '../../wire/tags.js'
import type { SendWait } from '../../flowControl/SendWaits.js'
import type { Urgency } from '../../flowControl/credit.js'
import type { WireQueue } from '../../flowControl/server/waitingPublishes.js'
import { SeqQueue } from '../SeqQueue.js'
import { DrainRate } from '../../flowControl/DrainRate.js'
import { EVERY_STREAM, OWN_STREAM } from '../ownStream.js'

/** When a channel's unconfirmed data was dated, at a loss of its page's wire. */
type Stall = { since: number }
/** The publishes that went, by seq, oldest first, and their bodies' bytes. */
type Dropped = { seqs: number[]; bytes: number }

/** A channel's replay and confirmation records in seq order. Once a handed publish is superseded, only its
 *  confirmation record stays until the wire confirms it or is replaced. */
class ServerReplay {
  private readonly frames = new SeqQueue<Uint8Array<ArrayBuffer>>()
  private readonly publishes = new PublishQueue()
  private readonly account: MemoryAccount
  private issuedSeq = 0
  private pushedSeq = 0
  /** The seq of an end it sent without keeping it, `maxMemory` having no room for it; 0 once its page has it. */
  private unkeptEnd = 0
  /** When its page last began moving to a wire: what it hadn't confirmed then is confirmed over that wire. */
  private movedAt = 0
  private stallDate: Stall | null = null
  /** Bytes the page confirmed and publish bytes awaiting confirmation, including superseded ones. */
  private confirmedBytes = 0
  private unconfirmedPublishBytes = 0
  private supersededBytes = 0
  private leastConfirmAtMs = Number.POSITIVE_INFINITY
  private leastConfirmBytes = 0
  /** The rate its page confirms at: a publish that went behind others measures what crossed ahead of it, over what its
   *  confirmation took past the least. */
  private readonly confirms = new DrainRate()
  /** How many lossy publishes of each stream it holds, from its first lossy publish on: until then every publish is
   *  owed, and nothing below walks. */
  private lossyHeld: Map<string, number> | null = null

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
    const bytes = frame.byteLength + HELD_SEND_OVERHEAD_BYTES
    // An end that doesn't fit goes unkept: a page that misses it gets a replay loss in its place (`lacksEndAfter`).
    const tag = frame[0]
    if (tag !== undefined && isClosingTag(tag) && !channelMemory.hasRoomFor(bytes)) {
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
    const alone = this.publishes.length === 0 && this.frames.length === 0
    this.publishes.push(seq, index, body, performance.now(), alone, this.confirmedBytes)
    this.unconfirmedPublishBytes += body.frame.byteLength
    this.account.hold(body)
    const { stream } = body
    if (body.lossy && stream !== null) {
      this.lossyHeld ??= new Map()
      this.lossyHeld.set(stream, (this.lossyHeld.get(stream) ?? 0) + 1)
    }
  }

  /** The least a publish waits for its page's confirmation, its own transfer aside: `Infinity` before the first. */
  get leastConfirmMs(): number {
    if (!Number.isFinite(this.leastConfirmAtMs)) return Number.POSITIVE_INFINITY
    const rate = this.confirms.rate
    return rate > 0 ? Math.max(0, this.leastConfirmAtMs - this.leastConfirmBytes / rate) : this.leastConfirmAtMs
  }

  /** Since when its page hasn't confirmed what it holds, across the page's losses of its wire; null while the page
   *  confirms something of it after each. */
  get stall(): Stall | null {
    return this.stallDate
  }

  /** Whether it holds something its page hasn't confirmed. */
  get unconfirmed(): boolean {
    return this.frames.length > 0 || this.unconfirmedPublishBytes > this.supersededBytes
  }

  /** Its page's wire went at `at`: what the page hasn't confirmed is dated from then, unless it is already. */
  dateStall(at: number): void {
    if (this.stallDate === null && this.unconfirmed) this.stallDate = { since: at }
  }

  /** The page has every frame through `lastSeq`, which a reconnect never asks for again: they go. */
  acknowledge(lastSeq: number, heldMs = 0): void {
    if (lastSeq >= this.unkeptEnd) this.unkeptEnd = 0
    const frames = this.frames.indexAfter(lastSeq)
    for (let i = 0; i < frames; i++) {
      this.confirmedBytes += this.frames.at(i).byteLength
      this.letFrameGo(this.frames.at(i))
    }
    this.frames.dropOldest(frames)
    const publishes = this.publishes.indexAfter(lastSeq)
    if (frames > 0 || publishes > 0) this.stallDate = null
    if (publishes === 0) return
    // Only the oldest can be alone: the others were sent while it was unconfirmed.
    const alone = this.publishes.wasAlone(0)
    const newest = publishes - 1
    const sentAt = this.publishes.timeAt(newest)
    const confirmedBefore = this.publishes.confirmedBefore(newest)
    const hold = heldMs > 0 && this.publishes.seqAt(newest) === lastSeq ? heldMs : 0
    for (let i = 0; i < publishes; i++) {
      const body = this.publishes.bodyAt(i)
      this.confirmedBytes += publishBytes(body)
      this.letPublishGo(body)
    }
    this.publishes.dropOldest(publishes)
    // Sent before the wire its confirmation came on: its page may have had it long before.
    if (sentAt < this.movedAt) return
    const confirmMs = Math.max(1, performance.now() - sentAt - hold)
    const bytes = this.confirmedBytes - confirmedBefore
    const lone = publishes === 1 && alone
    // Both hold the round trip: past the quickest by half its bytes or more, what lies between is the rate.
    if (
      !lone &&
      Number.isFinite(this.leastConfirmAtMs) &&
      bytes - this.leastConfirmBytes >= this.leastConfirmBytes / 2 &&
      confirmMs > this.leastConfirmAtMs
    )
      this.confirms.measured((bytes - this.leastConfirmBytes) / (confirmMs - this.leastConfirmAtMs))
    if (lone || confirmMs < this.leastConfirmAtMs) {
      this.leastConfirmAtMs = confirmMs
      this.leastConfirmBytes = bytes
    }
  }

  /** The frames after `afterSeq` in seq order, including each retained publish's head and body. */
  getAfter(afterSeq: number): Uint8Array<ArrayBuffer>[] {
    const out: Uint8Array<ArrayBuffer>[] = []
    let f = this.frames.indexAfter(afterSeq)
    let p = this.publishes.indexAfter(afterSeq)
    while (f < this.frames.length || p < this.publishes.length) {
      if (p >= this.publishes.length || (f < this.frames.length && this.frames.seqAt(f) < this.publishes.seqAt(p))) {
        out.push(this.frames.at(f++))
        continue
      }
      const body = this.publishes.bodyAt(p)
      if (typeof body !== 'number')
        out.push(encode.publishTo(this.publishes.indexAt(p), this.publishes.seqAt(p)), body.frame)
      p++
    }
    return out
  }

  /** Nothing is owed to a reconnect, including an end it couldn't keep. */
  get isEmpty(): boolean {
    return this.frames.length === 0 && this.unconfirmedPublishBytes === this.supersededBytes && this.unkeptEnd === 0
  }

  /** Whether all it holds is frames `test` passes, no publish among them. */
  holdsOnly(test: (frame: Uint8Array<ArrayBuffer>) => boolean): boolean {
    if (this.unconfirmedPublishBytes > this.supersededBytes) return false
    for (let i = 0; i < this.frames.length; i++) if (!test(this.frames.at(i))) return false
    return true
  }

  /** The bytes a newer lossy publish of this stream can replace. */
  replaceableHeld(stream: string, unhanded: number): number {
    let held = 0
    const firstUnhanded = this.publishes.length - unhanded
    this.walkReplaceable(stream, (index, body) => {
      held += index >= firstUnhanded ? body.heldBytes : body.frame.byteLength
    })
    return held
  }

  /** Its newest `droppable` publishes go, for a newer one to take their place: the page's `info.seq` shows what it
   *  skipped. Receipts stay. The older ones are on the wire, which a reconnect may have to send again. */
  dropUnhanded(droppable: number): Dropped {
    const dropped: Dropped = { seqs: [], bytes: 0 }
    for (let i = Math.min(this.publishes.length, droppable); i > 0; i--) {
      dropped.seqs.push(this.publishes.seqAt(this.publishes.length - 1))
      const body = this.publishes.pop()
      dropped.bytes += publishBytes(body)
      this.letPublishGo(body)
    }
    dropped.seqs.reverse()
    return dropped
  }

  /** A handed publish no longer needs its payload for replay, but its wire can still confirm its bytes. */
  dropSuperseded(stream: string, unhanded = Number.POSITIVE_INFINITY): Dropped {
    const goes: number[] = []
    const firstUnhanded = this.publishes.length - unhanded
    this.walkReplaceable(stream, (index, body) => {
      if (index >= firstUnhanded) goes.push(index)
      else {
        this.publishes.forgetBody(index, body.frame.byteLength)
        this.letPublishGo(body)
        this.supersededBytes += body.frame.byteLength
        this.unconfirmedPublishBytes += body.frame.byteLength
        this.account.hold(PublishBody.recordBytes)
      }
    })
    return this.take(goes)
  }

  /** A close. Of its newest `droppable`, each stream, or only `stream`, keeps its newest lossy publish and those its
   *  page is owed; the lossy ones a newer one of their stream made stale go. */
  dropStaleLossy(droppable: number, only?: string): Dropped {
    const newestKept = new Set<string>()
    const goes: number[] = []
    this.walkNewest(droppable, (index, { stream }, owed) => {
      if (owed || stream === null || (only !== undefined && stream !== only)) return
      if (newestKept.has(stream)) goes.push(index)
      else newestKept.add(stream)
    })
    return this.take(goes)
  }

  /** An abort drops lossy publishes among its newest `droppable` unless a plain publish followed them. */
  dropLossy(droppable: number): Dropped {
    if (this.lossyHeld === null) return { seqs: [], bytes: 0 }
    const goes: number[] = []
    this.walkNewest(droppable, (index, _body, owed) => {
      if (!owed) goes.push(index)
    })
    return this.take(goes)
  }

  /** Shedding. Where its holder holds more than `toBytes` and one of its newest `droppable` publishes would have to go
   *  (any at 0; above 0, one its page is owed), the oldest of them goes with every frame after it, receipts too, so
   *  nothing reaches the page past the gap. Returns how many publishes went. */
  dropFromGap(toBytes: number, droppable: number): number {
    const waiting = Math.min(this.publishes.length, droppable)
    if (waiting === 0 || this.account.heldBytes <= toBytes) return 0
    if (toBytes > 0 && !this.owedOver(toBytes, waiting)) return 0
    const gap = this.publishes.seqAt(this.publishes.length - waiting)
    while (this.frames.length > 0 && this.frames.seqAt(this.frames.length - 1) >= gap)
      this.letFrameGo(this.frames.pop())
    for (let i = 0; i < waiting; i++) this.letPublishGo(this.publishes.pop())
    return waiting
  }

  /** Its page began moving to a wire, or attached one: what it hasn't confirmed is confirmed over that wire. */
  moving(): void {
    this.movedAt = performance.now()
  }

  /** Drops confirmation records that a replacement wire cannot acknowledge. */
  discardSuperseded(): { bytes: number; messages: number } | undefined {
    const bytes = this.supersededBytes
    if (bytes === 0) return
    const messages = this.publishes.discardForgotten((bytes) => this.letPublishGo(bytes))
    return { bytes, messages }
  }

  /** Since when the oldest publish its page hasn't confirmed waits for that: since it was sent, or since its page began
   *  moving to the wire that confirms it. `undefined` with none. */
  get unconfirmedSince(): number | undefined {
    return this.publishes.length > 0 ? Math.max(this.publishes.timeAt(0), this.movedAt) : undefined
  }

  /** The publish bytes its page hasn't confirmed behind the oldest, which it may be taking now. */
  get publishBytesBehindOldest(): number {
    return this.publishes.length > 0 ? this.unconfirmedPublishBytes - publishBytes(this.publishes.bodyAt(0)) : 0
  }

  /** Unconfirmed bytes that only the wire can still be holding, after their replay payloads went. */
  get supersededPublishBytes(): number {
    return this.supersededBytes
  }

  /** The rate its page confirms publishes at, in bytes per ms: 0 before a confirmation measured it. */
  get confirmRate(): number {
    return this.confirms.rate
  }

  /** The body of the newest publish it holds. */
  newestPublish(): PublishBody | undefined {
    const newest = this.publishes.length > 0 ? this.publishes.bodyAt(this.publishes.length - 1) : undefined
    return typeof newest === 'number' ? undefined : newest
  }

  dispose(): void {
    this.stallDate = null
    while (this.frames.length > 0) this.letFrameGo(this.frames.pop())
    while (this.publishes.length > 0) this.letPublishGo(this.publishes.pop())
  }

  private walkReplaceable(stream: string, visit: (index: number, body: PublishBody) => void): void {
    let lossyLeft = this.lossyHeld?.get(stream) ?? 0
    if (lossyLeft === 0) return
    // A channel's last reliable frame also protects the lossy sends before it.
    const lastFrame = stream === OWN_STREAM && this.frames.length > 0 ? this.frames.seqAt(this.frames.length - 1) : 0
    this.walkNewest(Number.POSITIVE_INFINITY, (index, body, owed) => {
      if (lastFrame > 0 && this.publishes.seqAt(index) <= lastFrame) return false
      if (body.stream !== stream) return
      if (owed) return false
      visit(index, body)
      return --lossyLeft > 0
    })
  }

  /** Walks its newest `count` publishes from the newest. `owed`: its page must get it, as a plain one, or as a lossy one
   *  that a plain one of its stream, or of every stream, followed. `visit` returns false to stop. */
  private walkNewest(count: number, visit: (index: number, body: PublishBody, owed: boolean) => boolean | void): void {
    let followed: Set<string> | null = null
    const oldest = Math.max(0, this.publishes.length - count)
    for (let i = this.publishes.length - 1; i >= oldest; i--) {
      const body = this.publishes.bodyAt(i)
      if (typeof body === 'number') continue
      const { stream, lossy } = body
      const owed =
        !lossy || stream === null || (followed !== null && (followed.has(stream) || followed.has(EVERY_STREAM)))
      if (!lossy && stream !== null) (followed ??= new Set()).add(stream)
      if (visit(i, body, owed) === false) return
    }
  }

  /** Whether more than one publish its page is owed is among its newest `waiting`, and what it holds without the
   *  replaceable ones among them is over `toBytes`. */
  private owedOver(toBytes: number, waiting: number): boolean {
    if (this.lossyHeld === null) return waiting > 1
    let owedCount = 0
    let replaceableBytes = 0
    this.walkNewest(waiting, (_index, body, owed) => {
      if (owed) owedCount++
      else replaceableBytes += body.frame.byteLength
    })
    return owedCount > 1 && this.account.heldBytes - replaceableBytes > toBytes
  }

  /** Takes out the publishes at `indices`, newest first. */
  private take(indices: readonly number[]): Dropped {
    const dropped: Dropped = { seqs: [], bytes: 0 }
    for (const index of indices) {
      dropped.seqs.push(this.publishes.seqAt(index))
      const body = this.publishes.removeAt(index)
      dropped.bytes += publishBytes(body)
      this.letPublishGo(body)
    }
    dropped.seqs.reverse()
    return dropped
  }

  private pushed(seq: number): void {
    assert(seq <= this.issuedSeq && seq >= this.pushedSeq)
    this.pushedSeq = seq
  }

  private letFrameGo(frame: Uint8Array<ArrayBuffer>): void {
    this.account.letGo(frame.byteLength + HELD_SEND_OVERHEAD_BYTES)
  }

  private letPublishGo(body: PublishBody | number): void {
    this.unconfirmedPublishBytes -= publishBytes(body)
    if (typeof body === 'number') {
      this.supersededBytes -= body
      this.account.letGo(PublishBody.recordBytes)
      return
    }
    this.account.letGo(body)
    const { stream } = body
    if (!body.lossy || stream === null || this.lossyHeld === null) return
    const held = this.lossyHeld.get(stream) ?? 0
    if (held > 1) this.lossyHeld.set(stream, held - 1)
    else this.lossyHeld.delete(stream)
  }
}

function publishBytes(body: PublishBody | number): number {
  return typeof body === 'number' ? body : body.frame.byteLength
}

/** Publish records in seq order, with a byte count in place of a superseded body that the wire already took. */
class PublishQueue {
  private readonly bodies: (PublishBody | number | undefined)[] = []
  private readonly seqs: number[] = []
  private readonly indexes: number[] = []
  private readonly sentAt: number[] = []
  private readonly confirmed: number[] = []
  private readonly alone: boolean[] = []
  private head = 0

  get length(): number {
    return this.bodies.length - this.head
  }

  seqAt(i: number): number {
    const seq = this.seqs[this.head + i]
    assert(seq !== undefined)
    return seq
  }

  bodyAt(i: number): PublishBody | number {
    const body = this.bodies[this.head + i]
    assert(body !== undefined)
    return body
  }

  /** Keeps only the byte count of a superseded publish until its wire confirms it. */
  forgetBody(i: number, bytes: number): void {
    this.bodies[this.head + i] = bytes
  }

  discardForgotten(release: (bytes: number) => void): number {
    let discarded = 0
    for (let i = this.length - 1; i >= 0; i--) {
      const body = this.bodyAt(i)
      if (typeof body !== 'number') continue
      this.removeAt(i)
      release(body)
      discarded++
    }
    return discarded
  }

  indexAt(i: number): number {
    const index = this.indexes[this.head + i]
    assert(index !== undefined)
    return index
  }

  timeAt(i: number): number {
    const time = this.sentAt[this.head + i]
    assert(time !== undefined)
    return time
  }

  confirmedBefore(i: number): number {
    const confirmed = this.confirmed[this.head + i]
    assert(confirmed !== undefined)
    return confirmed
  }

  wasAlone(i: number): boolean {
    return this.alone[this.head + i] === true
  }

  indexAfter(seq: number): number {
    const seqs = this.seqs
    let i = this.head
    let issued = seqs[i]
    while (issued !== undefined && issued <= seq) issued = seqs[++i]
    return i - this.head
  }

  push(seq: number, index: number, body: PublishBody, at: number, alone: boolean, confirmedBefore: number): void {
    this.bodies.push(body)
    this.seqs.push(seq)
    this.indexes.push(index)
    this.sentAt.push(at)
    this.alone.push(alone)
    this.confirmed.push(confirmedBefore)
  }

  dropOldest(count: number): void {
    if (count === 0) return
    const head = this.head + count
    if (head >= this.bodies.length) return this.clear()
    if (head >= this.bodies.length - head) {
      discardPrefix(this.bodies, head)
      discardPrefix(this.seqs, head)
      discardPrefix(this.indexes, head)
      discardPrefix(this.sentAt, head)
      discardPrefix(this.alone, head)
      discardPrefix(this.confirmed, head)
      this.head = 0
      return
    }
    for (let i = this.head; i < head; i++) this.bodies[i] = undefined
    this.head = head
  }

  pop(): PublishBody | number {
    const body = this.bodies.pop()
    assert(body !== undefined)
    if (this.head >= this.bodies.length) this.clear()
    else {
      this.seqs.pop()
      this.indexes.pop()
      this.sentAt.pop()
      this.alone.pop()
      this.confirmed.pop()
    }
    return body
  }

  /** Takes out the record at `i`, from among the newest. */
  removeAt(i: number): PublishBody | number {
    const body = this.bodyAt(i)
    const at = this.head + i
    this.bodies.splice(at, 1)
    this.seqs.splice(at, 1)
    this.indexes.splice(at, 1)
    this.sentAt.splice(at, 1)
    this.alone.splice(at, 1)
    this.confirmed.splice(at, 1)
    if (this.head >= this.bodies.length) this.clear()
    return body
  }

  private clear(): void {
    this.bodies.length = 0
    this.seqs.length = 0
    this.indexes.length = 0
    this.sentAt.length = 0
    this.alone.length = 0
    this.confirmed.length = 0
    this.head = 0
  }
}

/** Moves the live slots forward before releasing the discarded tail. */
function discardPrefix<T>(items: (T | undefined)[], count: number): void {
  const remaining = items.length - count
  for (let i = 0; i < remaining; i++) items[i] = items[count + i]
  items.length = remaining
}

interface PeerSender extends WireQueue {
  /** How long a lossy page on the wire may leave a publish unconfirmed before it counts as behind, where a confirmation
   *  takes at least `roundTrip` ms: `Infinity` before one was measured. */
  behindAfter(roundTrip: number): number
  send(frame: Uint8Array): void
  sendPublish(index: number, seq: number, body: Uint8Array<ArrayBuffer>): void
  /** Sends `frame` in the next message the wire sends, where it can carry one (see `PieceSender.carry`). */
  carry(frame: Uint8Array): void
  /** Bytes the wire holds for the peer, not yet written out; `undefined` where the runtime can't tell. */
  bufferedAmount(): number | undefined
  /** The wait the wire reports for the frames that go at once (see `SocketWait`). */
  sendWait(): SendWait
  /** The bytes the wire delivered in the `ms` before the frame it's handling arrived. */
  deliveredBefore(ms: number): number
  /** Ends the wire, as a frame that breaks the protocol does. */
  terminate(): void
}

type IndexedPeerOptions = {
  sender: PeerSender
  index: number
  replay: ServerReplay
}

/** Encodes a channel's frames with its index; a sequenced one joins the replay buffer as it goes to the wire. */
class IndexedPeer {
  readonly sender: PeerSender
  readonly index: number
  private replay: ServerReplay

  constructor({ sender, index, replay }: IndexedPeerOptions) {
    this.sender = sender
    this.index = index
    this.replay = replay
  }

  /** Encodes `data` by `encodeFrame` at the next seq; `onQueued` gets its seq before the wire has it. Returns the bytes
   *  the frame counts against flow control. */
  sendSequenced<T>(encodeFrame: SequencedEncoder<T>, data: T, onQueued?: (seq: number) => void): number {
    const seq = this.replay.nextSeq()
    const frame = encodeFrame(this.index, data, seq)
    onQueued?.(seq)
    this.commit(seq, frame)
    return frame.byteLength
  }

  /** Sends `body` behind a head naming this channel and its next seq; both join the replay and the wire in one call. */
  sendPublish(body: PublishBody): void {
    this.sendBehindHead(this.replay.nextSeq(), body)
  }

  /** Sends `data` by `encodeFrame` at the next seq as a publish of this channel's own, which a newer one may replace while
   *  it waits on the wire. Returns the bytes the frame counts against flow control. */
  sendOwn<T>(encodeFrame: SequencedEncoder<T>, data: T): number {
    const seq = this.replay.nextSeq()
    const frame = encodeFrame(this.index, data, seq)
    this.sendBehindHead(seq, new PublishBody(frame, OWN_STREAM, true))
    return frame.byteLength
  }

  /** Send an acknowledgement response for a message the client sent.
   *  ACK_RES frames use the normal sequenced send path and are replayable on reconnect. */
  sendAckRes(ackedSeq: number, result: string, status: AckResultStatus = ACK_STATUS.OK): void {
    const seq = this.replay.nextSeq()
    this.commit(seq, encode.ackRes(this.index, seq, ackedSeq, result, status))
  }

  sendCloseRequest(timeoutMs: number): void {
    const seq = this.replay.nextSeq()
    this.commit(seq, encode.close(this.index, timeoutMs, seq))
  }

  /** `lastSeq`: the last seq the server read from the page on this channel. */
  sendCloseAck(lastSeq: number): void {
    const seq = this.replay.nextSeq()
    this.commit(seq, encode.closeAck(this.index, lastSeq, seq))
  }

  /** `lastSeq`: as `sendCloseAck`'s. */
  sendCloseDone(lastSeq: number): void {
    const seq = this.replay.nextSeq()
    this.commit(seq, encode.closeDone(this.index, lastSeq, seq))
  }

  /** `lastSeq`: the last seq the server has of what the page sent on the channel. */
  sendByteLimit(limit: number, lastSeq: number, urgency: Urgency): void {
    this.sendLimit(encode.window(this.index, limit, lastSeq), urgency)
  }

  sendMessageLimit(limit: number, urgency: Urgency): void {
    this.sendLimit(encode.msgWindow(this.index, limit), urgency)
  }

  sendBdpPing(probe: number): void {
    this.sender.send(encode.bdpPing(this.index, probe))
  }

  sendBdpPingAck(probe: number, backlog: number, pathRtt: number): void {
    this.sender.send(encode.bdpPingAck(this.index, probe, backlog, pathRtt))
  }

  sendWanted(version: number): void {
    this.sender.send(encode.wanted(this.index, version))
  }

  /** How many of its publishes no wire has taken: their heads still wait in its wire's queue, and they are the replay's
   *  newest. */
  unhanded(): number {
    return this.sender.waitingPublishes(this.index)
  }

  /** For an aborted channel: takes its messages of which the socket has no byte back from the wire's queue and the
   *  replay, whose newest they are: its lossy ones (`WireQueue.dropUngiven`). */
  dropUngivenLossy(): void {
    this.replay.dropUnhanded(this.sender.dropUngiven(this.index))
  }

  /** Takes back from the replay and the wire's queue its publishes that no wire has taken. */
  dropUnhanded(): Dropped {
    return this.offWire(this.replay.dropUnhanded(this.unhanded()))
  }

  /** Drops superseded replay entries. Only the wire's waiting suffix can be cancelled. */
  dropSuperseded(stream: string): Dropped {
    return this.offWire(this.replay.dropSuperseded(stream, this.unhanded()))
  }

  /** Takes back those of its lossy publishes, of every stream or only of `stream`, that no wire has taken and a newer
   *  one of their stream made stale. */
  dropStaleLossy(stream?: string): Dropped {
    return this.offWire(this.replay.dropStaleLossy(this.unhanded(), stream))
  }

  /** Takes back replaceable lossy publishes that no wire has taken. */
  dropUnhandedLossy(): Dropped {
    return this.offWire(this.replay.dropLossy(this.unhanded()))
  }

  private offWire(dropped: Dropped): Dropped {
    if (dropped.seqs.length > 0) this.sender.dropWaitingPublishes(this.index, dropped.seqs)
    return dropped
  }

  private sendLimit(frame: Uint8Array, urgency: Urgency): void {
    if (urgency === 'acknowledgement') this.sender.carry(frame)
    else this.sender.send(frame)
  }

  private sendBehindHead(seq: number, body: PublishBody): void {
    this.replay.pushPublish(seq, this.index, body)
    this.sender.sendPublish(this.index, seq, body.frame)
  }

  /** Sends `frame` of `seq`, kept to replay, so a frame a dead wire lost goes again. */
  private commit(seq: number, frame: Uint8Array<ArrayBuffer>): void {
    this.replay.push(seq, frame)
    this.sender.send(frame)
  }
}
