export { SendQueue }
export type { FrameAt, HeldFrame, ReleasedFrame, SendQueueOwner }

import { assert, assertUsage } from '../../../utils/assert.js'
import type { ChannelRecord, ChannelTable } from './ChannelTable.js'
import type { ClientChannelTransport, MuxChannel, OutboundFrame, OutboundFrameKind } from './ClientConnection.js'
import { Fifo } from '../../../utils/Fifo.js'
import { TAG, isSequencedTag } from '../../wire/tags.js'
import { readTag, readU16 } from '../../wire/header.js'

type BufferedFrame = {
  frame: Uint8Array<ArrayBuffer>
  /** The frame retains its kind while queued. */
  kind: OutboundFrameKind
  channelIx: number
  seq?: number
  waitingSince: number
  receivedAt?: number
}
/** A sequenced frame waiting for the transport to take it; `order` is its place among all that waited. Its `seq` is the
 *  one its channel's replay takes it at as it goes: none where the replay holds it already. */
type HeldFrame = BufferedFrame & { order: number }
/** A frame `sendReplayed` hands: with a `seq`, a sequenced frame that never went, which its channel's replay takes at
 *  that seq as it goes, and in which a newer frame may take its place till then; else one that goes as it is. */
type ReleasedFrame = (HeldFrame & { seq: number }) | (OutboundFrame & { seq?: undefined })
/** A channel's last frame while it waits: `forHeadroom` for the transport to take it, else held. */
type QueuedLast = { record: ChannelRecord; entry: BufferedFrame; forHeadroom: boolean }
/** Encode a frame with its channel index and sequence number. */
type FrameAt = (record: ChannelRecord, seq: number) => Uint8Array<ArrayBuffer>

/** Key credit reports by channel and frame type so newer reports can replace older ones. */
function limitKey({ frame, channelIx }: BufferedFrame): number | null {
  return frame[0] === TAG.WINDOW || frame[0] === TAG.MSG_WINDOW ? channelIx * 256 + frame[0] : null
}

/** The connection and transport that own the send queue. */
interface SendQueueOwner {
  /** False while a RECONCILE or an upgrade holds sends back. */
  readonly sendsOpen: boolean
  /** While RECONCILE is in flight, the wire can still accept frames for some attached channels. */
  readonly liveWire: boolean
  /** Whether the wire can accept this channel's frames during RECONCILE. */
  takesLive(record: ChannelRecord): boolean
  /** The connection is between reconnect attempts. */
  readonly reconnecting: boolean
  readonly transport: ClientChannelTransport
  /** The largest frame the server accepts from `channel`. */
  maxFrameBytesOf(channel: MuxChannel): number
}

type SendQueueOptions = {
  owner: SendQueueOwner
  channels: ChannelTable
}

/** Queues frames until reconciliation and transport capacity allow them to be sent in order. */
class SendQueue {
  private readonly owner: SendQueueOwner
  private readonly channels: ChannelTable
  /** Frames held in order while sends are held back, or till the server attaches their channel (ATTACH_RESULT). */
  private sendBuffer: BufferedFrame[] = []
  /** How many frames at the front of `sendBuffer` are known to be of channels the server awaits, which hold nothing
   *  back; any change to the buffer but a push, and an attachment's drain, starts it over. */
  private awaitedPrefix = 0
  /** The channels whose sequenced frames wait for the transport to take them (`ChannelRecord.waiting`), in the order
   *  they take turns: no channel's backlog holds up another's. */
  private turns: ChannelRecord[] = []
  private waitingForHeadroomBytes = 0
  /** How many frames waited for the transport: the order they go back in where the wire drops. */
  private waited = 0
  /** How many times the wire dropped (`onWireDisconnected`): a loop handing frames stops once one of them ended it. */
  private wiresLost = 0
  /** The frames `sendReplayed` hands, from `next` on, which a send made meanwhile joins: where one of them ends the
   *  wire, `onWireDisconnected` takes back those that never went. */
  private handing: { frames: ReleasedFrame[]; next: number } | null = null
  /** The sequenced frames handed to the transport, across the connection's channels: the order a replay keeps. */
  private handed = 0

  constructor({ owner, channels }: SendQueueOptions) {
    this.owner = owner
    this.channels = channels
  }

  /** Bytes of the frames waiting for the transport's headroom. */
  get waitingBytes(): number {
    return this.waitingForHeadroomBytes
  }

  /** Nothing waits to go. */
  get idle(): boolean {
    return this.sendBuffer.length === 0 && this.turns.length === 0
  }

  /** Sends behind its channel's frames waiting for the transport, and behind those `sendReplayed` hands; holds it
   *  while sends are held back or its channel isn't attached. */
  send(record: ChannelRecord, seq: number, frame: Uint8Array<ArrayBuffer>, kind: OutboundFrameKind): void {
    if (!this.canSendImmediately(record)) {
      this.sendBuffer.push({ frame, kind, channelIx: record.ix, seq, waitingSince: performance.now() })
      return
    }
    const { transport } = this.owner
    const { handing } = this
    if (handing === null && !isWaiting(record) && transport.takes(record.ix, frame.byteLength)) {
      record.replay.push(seq, frame, kind, ++this.handed)
      transport.sendFrame({ kind, frame })
      return
    }
    const held = { frame, kind, channelIx: record.ix, seq, waitingSince: performance.now(), order: this.waited++ }
    // A send from inside a handoff (a custom `fetch`) must not pass the channel's frames still to hand.
    if (handing === null) this.waitForHeadroom(record, held)
    else handing.frames.push(held)
  }

  /** Validate the frame before taking a sequence number, then report its sequence and size after handing it off. */
  sendSequenced(
    channel: MuxChannel,
    kind: 'data' | 'ack' | 'control',
    frameAt: FrameAt,
    onQueued?: (seq: number) => void,
  ): { seq: number; byteLength: number } | null {
    const record = this.channels.of(channel)
    if (record === undefined) return null
    const frame = this.fitting(channel, frameAt(record, record.replay.seq + 1))
    const seq = record.replay.nextSeq()
    onQueued?.(seq)
    // Flush data that uses the remaining credit so the peer can grant more without waiting for a batch.
    const goesNow = kind === 'data' && !channel._attach.sendCredit.leavesCredit(frame.byteLength)
    this.send(record, seq, frame, goesNow ? 'control' : kind)
    return { seq, byteLength: frame.byteLength }
  }

  /** Sends the frame `frameOf` makes for `channel` without a seq, or holds it as `send` does: a late WINDOW is still
   *  right, its limit cumulative. A WINDOW goes with `receivedAt`, the arrival of the newest seq it names, if it is a
   *  lossy value. False, sending nothing, once the channel sends nothing more. */
  sendUnsequenced(
    channel: MuxChannel,
    kind: OutboundFrameKind,
    frameOf: (record: ChannelRecord) => Uint8Array<ArrayBuffer>,
    receivedAt?: number,
  ): boolean {
    const record = this.channels.of(channel)
    if (record === undefined) return false
    const frame = frameOf(record)
    if (!this.canSendImmediately(record)) {
      this.sendBuffer.push({ frame, kind, channelIx: record.ix, waitingSince: performance.now(), receivedAt })
      return true
    }
    this.owner.transport.sendFrame({ kind, frame, receivedAt })
    return true
  }

  /** Throws where the frame `frameAt` makes at `channel`'s next seq is larger than the server accepts, as its send
   *  would: for a send held before it takes a seq, as a frame's header has the same size at any seq. */
  assertFits(channel: MuxChannel, frameAt: FrameAt): void {
    const record = this.channels.of(channel)
    if (record !== undefined) this.fitting(channel, frameAt(record, record.replay.seq + 1))
  }

  /** Replace the most recent frame if it is still queued. */
  replaceHeld(channel: MuxChannel, seq: number, frameAt: FrameAt): boolean {
    const queued = this.queuedLast(channel, seq)
    if (queued !== null) this.swap(queued, frameAt(queued.record, seq))
    return queued !== null
  }

  /** Puts the frame `frameAt` makes in the place of `channel`'s frame `seq` while that waits, is the channel's last, and
   *  the page is behind, and returns the bytes it adds over that one: null once it went, as the wire then has it, once
   *  the channel sent a frame after it, which must not arrive ahead of what takes its place, or while the link keeps
   *  up. A page with no wire, and a channel no wire has opened yet, have no link to keep up with. */
  replaceWaiting(channel: MuxChannel, seq: number, frameAt: FrameAt): number | null {
    const queued = this.queuedLast(channel, seq)
    if (queued === null) return null
    const { record, entry, forHeadroom } = queued
    const away = !forHeadroom && (this.owner.reconnecting || record.state.tag === 'pending')
    // Behind by the channel's own oldest waiting frame: another channel's backlog doesn't make it behind.
    const oldest = forHeadroom ? record.waiting?.peek() : this.heldOf(record.ix).next().value
    if (!away && !this.isBehind(oldest ?? entry)) return null
    return this.swap(queued, this.fitting(channel, frameAt(record, seq)))
  }

  /** `channel`'s frame `seq` while it is the channel's last and still waits, for headroom or held. */
  private queuedLast(channel: MuxChannel, seq: number): QueuedLast | null {
    const record = this.channels.of(channel)
    if (record === undefined || seq !== record.replay.seq) return null
    for (const entry of record.waiting ?? []) if (entry.seq === seq) return { record, entry, forHeadroom: true }
    for (const entry of this.heldOf(record.ix)) if (entry.seq === seq) return { record, entry, forHeadroom: false }
    return null
  }

  /** Puts `frame` in the place of the queued one, and returns the bytes it adds over that one. */
  private swap({ entry, forHeadroom }: QueuedLast, frame: Uint8Array<ArrayBuffer>): number {
    const added = frame.byteLength - entry.frame.byteLength
    if (forHeadroom) this.waitingForHeadroomBytes += added
    entry.frame = frame
    return added
  }

  /** Channel `ix`'s frames that wait outside its line, oldest first: those `sendReplayed` hasn't handed yet, then the
   *  buffer's. */
  private *heldOf(ix: number): Generator<BufferedFrame> {
    const { handing } = this
    if (handing !== null) {
      for (let i = handing.next; i < handing.frames.length; i++) {
        const released = handing.frames[i]!
        if (released.seq !== undefined && released.channelIx === ix) yield released
      }
    }
    for (const entry of this.sendBuffer) if (entry.channelIx === ix) yield entry
  }

  /** `frame`, where it is no larger than the server accepts from `channel`: the server ends any wire a larger frame
   *  arrives on, and the replay would send it again on the next one. */
  private fitting(channel: MuxChannel, frame: Uint8Array<ArrayBuffer>): Uint8Array<ArrayBuffer> {
    const maxFrameBytes = this.owner.maxFrameBytesOf(channel)
    assertUsage(
      frame.byteLength <= maxFrameBytes,
      `Channel message too large: ${frame.byteLength} bytes encoded, the server accepts ${maxFrameBytes} at most`,
    )
    return frame
  }

  /** Sends waiting frames while the transport takes them, a frame of each channel in turn, each channel's in order. A
   *  channel whose next frame the transport doesn't take, or that can't send yet (`canSendQueued`), is passed over for
   *  the rest of the call, as what it leaves only shrinks; the next call starts with the channels passed over, in the
   *  order they were. It stops once a frame it handed ended the wire (`onWireDisconnected`). */
  private sendWaiting(): void {
    const { turns, wiresLost } = this
    const { transport } = this.owner
    // One pass over `turns` in place, which keeps every waiting channel while frames go, for `onWireDisconnected` to
    // find: the channels passed over move up to its front, and a turn after one of each channel ahead goes to its end,
    // as does a channel that starts waiting meanwhile.
    let passedOver = 0
    for (let i = 0; i < turns.length; i++) {
      const record = turns[i]!
      const line = record.waiting
      const held = line?.peek()
      // Of `sendFrame`'s callbacks, only a wire loss empties a line or takes a turn out, and it ends the loop.
      assert(line && held !== undefined)
      const { frame, kind, seq } = held
      if (!this.canSendQueued(record) || !transport.takes(record.ix, frame.byteLength)) {
        turns[passedOver++] = record
        continue
      }
      line.shift()
      this.waitingForHeadroomBytes -= frame.byteLength
      if (line.length > 0) turns.push(record)
      if (seq !== undefined) record.replay.push(seq, frame, kind, ++this.handed)
      transport.sendFrame({ kind, frame, released: true })
      if (this.wiresLost !== wiresLost) return
    }
    turns.length = passedOver
  }

  /** Sends `frames` in order as the transport takes each, its channel's replay taking one that never went (with a `seq`)
   *  as it goes: one it doesn't take now waits for it in its channel's line, as do the channel's frames after it. Once
   *  one of them ended the wire, the rest is `onWireDisconnected`'s; once one threw, the rest waits in its channels'
   *  lines. */
  sendReplayed(frames: ReleasedFrame[]): void {
    if (frames.length === 0) return
    const { transport } = this.owner
    const { wiresLost } = this
    const handing = { frames, next: 0 }
    this.handing = handing
    try {
      while (handing.next < frames.length && this.wiresLost === wiresLost) {
        const released = frames[handing.next++]
        assert(released !== undefined)
        const { kind, frame, receivedAt } = released
        const record = isSequencedTag(readTag(frame)) ? this.channels.get(readU16(frame, 1)) : undefined
        if (record === undefined) {
          transport.sendFrame(released.seq === undefined ? released : { kind, frame, released: true, receivedAt })
        } else if (isWaiting(record) || !transport.takes(record.ix, frame.byteLength)) {
          this.waitForHeadroom(
            record,
            released.seq !== undefined
              ? released
              : {
                  frame,
                  kind,
                  channelIx: record.ix,
                  waitingSince: performance.now(),
                  receivedAt,
                  order: this.waited++,
                },
          )
        } else {
          // A frame of the replay has no `seq`: the replay holds it already.
          if (released.seq !== undefined) record.replay.push(released.seq, frame, kind, ++this.handed)
          transport.sendFrame({ kind, frame, released: true, receivedAt })
        }
      }
    } finally {
      if (this.handing === handing) this.takeBackHanding()
    }
  }

  /** Sends what channels not waiting for ATTACH_RESULT hold (see `drain`). */
  sendSendable(): void {
    this.sendReplayed(this.drain(this.isSendable))
  }

  /** Takes out, for the request that carries a RECONCILE, what channels not waiting for ATTACH_RESULT hold (see
   *  `drain`), a channel the server awaits left out, as its replay waits for its ATTACH_RESULT. Records in `stagedFrom`
   *  the first seq of each channel's frames, before the transport takes any: from it on, a channel's frames go from
   *  this queue, carried in the request or left waiting in the channel's line, and its RECONCILED's replay stops
   *  before it. */
  drainCarried(stagedFrom: Map<number, number>): ReleasedFrame[] {
    const frames = this.drain(this.isSendable)
    for (const entry of frames) {
      if (entry.seq !== undefined && !stagedFrom.has(entry.channelIx)) stagedFrom.set(entry.channelIx, entry.seq)
    }
    return frames
  }

  /** What an SSE wire's opening request carries behind its RECONCILE, which isn't handed one by one (`drainCarried`): of
   *  the sequenced frames, those the transport takes in that request, unless frames of their channel wait already; the
   *  others wait in their channel's line, to go behind it on the same wire. */
  drainForReconcile(stagedFrom: Map<number, number>): OutboundFrame[] {
    const { transport } = this.owner
    const carried: OutboundFrame[] = []
    let ahead = 0
    for (const released of this.drainCarried(stagedFrom)) {
      const { kind, frame, receivedAt } = released
      // `drain` keeps every sequenced frame's seq.
      if (released.seq !== undefined) {
        const record = this.channels.get(released.channelIx)
        assert(record !== undefined)
        if (isWaiting(record) || !transport.takes(record.ix, frame.byteLength, ahead)) {
          this.waitForHeadroom(record, released)
          continue
        }
        ahead += frame.byteLength
        record.replay.push(released.seq, frame, kind, ++this.handed)
      }
      carried.push({ kind, frame, released: true, receivedAt })
    }
    return carried
  }

  /** Takes out what `releasable` channels held, in order: from a held frame of a channel no RECONCILE named yet, or one
   *  a live wire doesn't take yet (`holdsBack`), every frame stays. Each sequenced frame keeps its seq for its replay
   *  to take as it goes. */
  drain(releasable: (ix: number) => boolean): ReleasedFrame[] {
    const frames: ReleasedFrame[] = []
    const sendBuffer = this.sendBuffer
    // Send only the newest WINDOW and MSG_WINDOW for each channel.
    const newestLimit = new Map<number, BufferedFrame>()
    for (const entry of sendBuffer) {
      const key = limitKey(entry)
      if (key !== null) newestLimit.set(key, entry)
    }
    let writeIx = 0
    let behind = false
    for (const entry of sendBuffer) {
      const { frame, kind, channelIx, seq, receivedAt } = entry
      if (behind || !releasable(channelIx)) {
        behind ||= this.channels.isUndeclared(channelIx) || this.holdsBack(channelIx)
        sendBuffer[writeIx++] = entry
        continue
      }
      const key = limitKey(entry)
      if (key !== null && newestLimit.get(key) !== entry) continue
      frames.push(
        seq === undefined ? { kind, frame, released: true, receivedAt } : { ...entry, seq, order: this.waited++ },
      )
    }
    sendBuffer.length = writeIx
    this.awaitedPrefix = 0
    return frames
  }

  /** Drop queued WANT frames already represented in RECONCILE. */
  dropWantFrames(wanting: Set<number>): void {
    this.awaitedPrefix = 0
    this.sendBuffer = this.sendBuffer.filter(({ channelIx, frame }) => !wanting.has(channelIx) || frame[0] !== TAG.WANT)
  }

  /** The channel indexes that still have queued frames. */
  queuedIxes(): Set<number> {
    const ixes = new Set<number>()
    for (const { channelIx } of this.sendBuffer) ixes.add(channelIx)
    for (const { ix } of this.turns) ixes.add(ix)
    return ixes
  }

  /** Drops all the channel holds, its ATTACH_RESULT wait included. On the server, the RECONCILE that releases it, or a
   *  new wire's RECONCILE that leaves it out, ends it too. */
  release(record: ChannelRecord): void {
    this.channels.release(record)
    this.dropQueue(record.ix)
  }

  /** Drop the channel's frames that have not left the queue or the transport. */
  dropQueue(ix: number): void {
    if (this.sendBuffer.length > 0) {
      this.sendBuffer = this.sendBuffer.filter(({ channelIx }) => channelIx !== ix)
      this.awaitedPrefix = 0
    }
    // A released record is no longer in the table: its turn names it.
    const at = this.turns.findIndex((turn) => turn.ix === ix)
    if (at !== -1) {
      this.dropLine(this.turns[at]!)
      this.turns.splice(at, 1)
    }
    this.owner.transport.dropQueued(ix)
  }

  clear(): void {
    this.sendBuffer = []
    this.awaitedPrefix = 0
    for (const record of this.turns) record.waiting = null
    this.turns = []
    this.waitingForHeadroomBytes = 0
  }

  private isBehind({ waitingSince }: BufferedFrame): boolean {
    return performance.now() - waitingSince > this.owner.transport.behindAfter
  }

  private canSendImmediately(record: ChannelRecord): boolean {
    if (this.owner.sendsOpen) return !record.awaited
    return this.owner.takesLive(record) && !this.holdsAhead()
  }

  /** An awaited channel does not block later frames for other channels. */
  private holdsAhead(): boolean {
    const sendBuffer = this.sendBuffer
    for (; this.awaitedPrefix < sendBuffer.length; this.awaitedPrefix++) {
      const entry = sendBuffer[this.awaitedPrefix]
      if (entry === undefined || this.channels.get(entry.channelIx)?.awaited !== true) return true
    }
    return false
  }

  private readonly isSendable = (ix: number): boolean => this.channels.get(ix)?.awaited !== true

  /** Whether channel `ix` can send a queued frame. */
  private readonly isRunnable = (ix: number): boolean => {
    const record = this.channels.get(ix)
    return record !== undefined && this.canSendQueued(record)
  }

  /** Whether `record` can send a queued frame: the server has its channel, and no RECONCILE out names it unless sends
   *  are open. */
  private canSendQueued(record: ChannelRecord): boolean {
    return !record.awaited && (this.owner.sendsOpen || this.owner.takesLive(record))
  }

  /** Sends what waits that may go now, in order: at an attachment, once a frame that held the rest back went, and once
   *  headroom returns. */
  sendRunnable(): void {
    if (!this.owner.sendsOpen && !this.owner.liveWire) return
    this.sendWaiting()
    this.sendReplayed(this.drain(this.isRunnable))
  }

  private waitForHeadroom(record: ChannelRecord, entry: HeldFrame): void {
    const line = (record.waiting ??= new Fifo())
    if (line.length === 0) this.turns.push(record)
    line.push(entry)
    this.waitingForHeadroomBytes += entry.frame.byteLength
  }

  /** Whether a frame blocks later frames during RECONCILE on an active wire. */
  private holdsBack(ix: number): boolean {
    if (this.owner.sendsOpen || !this.owner.liveWire) return false
    const record = this.channels.get(ix)
    return record !== undefined && !record.awaited && !this.owner.takesLive(record)
  }

  /** The wire stopped taking frames: what waited for it, and what `sendReplayed` hadn't handed yet, goes back to the
   *  front of the buffer, but for what the replays hold, which the next wire's replay sends. */
  onWireDisconnected(): void {
    this.wiresLost++
    this.takeBackHanding()
    const kept: HeldFrame[] = []
    for (const record of this.turns) this.dropLine(record, kept)
    this.turns = []
    this.requeue(kept)
  }

  /** The replays of `records` send their frames again from here (RECONCILED, ATTACH_RESULT): of what waits for the
   *  transport, what the replays hold goes, and the rest goes back to the front of the buffer, behind the replays. */
  beforeReplay(records: Iterable<ChannelRecord>): void {
    const kept: HeldFrame[] = []
    let dropped = false
    for (const record of records) {
      if (!isWaiting(record)) continue
      this.dropLine(record, kept)
      dropped = true
    }
    if (!dropped) return
    this.turns = this.turns.filter(isWaiting)
    this.requeue(kept)
  }

  /** Puts the frames `sendReplayed` hasn't handed yet in their channels' lines, but for what the replays hold and the
   *  frames of channels gone. */
  private takeBackHanding(): void {
    const { handing } = this
    if (handing === null) return
    this.handing = null
    const { frames, next } = handing
    for (let i = next; i < frames.length; i++) {
      const released = frames[i]!
      if (released.seq === undefined) continue
      const record = this.channels.get(released.channelIx)
      if (record !== undefined) this.waitForHeadroom(record, released)
    }
  }

  /** Puts `held` back at the front of the buffer, in the order it waited. */
  private requeue(held: HeldFrame[]): void {
    if (held.length === 0) return
    held.sort((a, b) => a.order - b.order)
    this.sendBuffer = [...held, ...this.sendBuffer]
    this.awaitedPrefix = 0
  }

  /** Empties `record`'s line, into `kept` if given, but for the frames its replay holds. */
  private dropLine(record: ChannelRecord, kept?: HeldFrame[]): void {
    for (const entry of record.waiting ?? []) {
      this.waitingForHeadroomBytes -= entry.frame.byteLength
      if (entry.seq !== undefined) kept?.push(entry)
    }
    record.waiting = null
  }
}

/** Whether frames of `record` wait for the transport: a new one goes behind them. */
function isWaiting(record: ChannelRecord): boolean {
  return record.waiting !== null && record.waiting.length > 0
}
