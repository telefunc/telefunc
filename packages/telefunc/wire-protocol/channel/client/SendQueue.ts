export { SendQueue }
export type { FrameAt, SendQueueOwner }

import { assert, assertUsage } from '../../../utils/assert.js'
import type { ChannelRecord, ChannelTable } from './ChannelTable.js'
import type { ClientChannelTransport, MuxChannel, OutboundFrame, OutboundFrameKind } from './ClientConnection.js'
import { TAG } from '../../wire/tags.js'
import { WireMux } from '../../flowControl/WireMux.js'

type BufferedFrame = {
  frame: Uint8Array<ArrayBuffer>
  /** The frame retains its kind while queued. */
  kind: OutboundFrameKind
  channelIx: number
  seq?: number
  waitingSince: number
  receivedAt?: number
}
type HeldFrame = BufferedFrame & { seq: number }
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
  /** Sequenced frames waiting for the transport to take them, in a lane per channel: no channel's backlog holds up
   *  another's. */
  private readonly waiting = new WireMux({ frameOf: (held: HeldFrame) => held.frame })
  /** The sequenced frames handed to the transport, across the connection's channels: the order a replay keeps. */
  private handed = 0

  constructor({ owner, channels }: SendQueueOptions) {
    this.owner = owner
    this.channels = channels
  }

  /** Bytes of the frames waiting for the transport to take them. */
  get waitingBytes(): number {
    return this.waiting.bytes
  }

  /** Nothing waits to go. */
  get idle(): boolean {
    return this.sendBuffer.length === 0 && this.waiting.size === 0
  }

  /** Sends behind its channel's frames waiting for the transport; holds it while sends are held back or its channel
   *  isn't attached. */
  send(record: ChannelRecord, seq: number, frame: Uint8Array<ArrayBuffer>, kind: OutboundFrameKind): void {
    if (!this.canSendImmediately(record)) {
      this.sendBuffer.push({ frame, kind, channelIx: record.ix, seq, waitingSince: performance.now() })
      return
    }
    const { transport } = this.owner
    if (this.waiting.lane(record.ix) === undefined && transport.takes(record.ix, frame.byteLength)) {
      record.replay.push(seq, frame, kind, ++this.handed)
      transport.sendFrame({ kind, frame })
      return
    }
    this.waitForHeadroom({ frame, kind, channelIx: record.ix, seq, waitingSince: performance.now() })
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
    // Behind by the channel's own oldest frame waiting: other channels' backlogs hold it up no more.
    const oldest = forHeadroom
      ? this.waiting.lane(record.ix)?.peek()
      : this.sendBuffer.find((held) => held.channelIx === record.ix)
    if (!away && !this.isBehind(oldest ?? entry)) return null
    return this.swap(queued, this.fitting(channel, frameAt(record, seq)))
  }

  /** `channel`'s frame `seq` while it is the channel's last and still waits, for headroom or held. */
  private queuedLast(channel: MuxChannel, seq: number): QueuedLast | null {
    const record = this.channels.of(channel)
    if (record === undefined || seq !== record.replay.seq) return null
    const isTheFrame = (entry: BufferedFrame) => entry.channelIx === record.ix && entry.seq === seq
    for (const entry of this.waiting.lane(record.ix) ?? []) {
      if (isTheFrame(entry)) return { record, entry, forHeadroom: true }
    }
    const entry = this.sendBuffer.find(isTheFrame)
    return entry === undefined ? null : { record, entry, forHeadroom: false }
  }

  /** Puts `frame` in the place of the queued one, and returns the bytes it adds over that one. */
  private swap({ entry, forHeadroom }: QueuedLast, frame: Uint8Array<ArrayBuffer>): number {
    const added = frame.byteLength - entry.frame.byteLength
    if (forHeadroom) this.waiting.bytes += added
    entry.frame = frame
    return added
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
   *  channel the server awaits, or whose next frame the transport doesn't take, passes its turn. A frame that ends the
   *  wire ends the turns (`onWireDisconnected`); one sent meanwhile joins its channel's lane. */
  sendWaiting(): void {
    const { transport } = this.owner
    this.waiting.turns((ix, lane) => {
      const record = this.channels.get(ix)
      const held = lane.peek()
      assert(record !== undefined && held !== undefined)
      if (record.awaited || !transport.takes(ix, held.frame.byteLength)) return 'passed'
      this.waiting.shift(ix)
      record.replay.push(held.seq, held.frame, held.kind, ++this.handed)
      transport.sendFrame({ kind: held.kind, frame: held.frame, released: true })
      return 'went'
    })
  }

  /** Drain frames for channels that are not waiting for ATTACH_RESULT. */
  drainSendable(): OutboundFrame[] {
    return this.drain(this.isSendable)
  }

  /** As `drainSendable`, recording in `carriedFrom` the first seq each channel's frames carry. */
  drainForReconcile(carriedFrom: Map<number, number>): OutboundFrame[] {
    for (const { channelIx, seq } of this.sendBuffer) {
      if (seq !== undefined && this.isSendable(channelIx) && !carriedFrom.has(channelIx)) {
        carriedFrom.set(channelIx, seq)
      }
    }
    return this.drain(this.isSendable)
  }

  /** Takes out what `releasable` channels held, in order: from a held frame of a channel no RECONCILE named yet, or one
   *  a live wire doesn't take yet (`holdsBack`), every frame stays. A sequenced frame the transport doesn't take with
   *  those taken out before it, or whose channel has frames waiting, joins its channel's lane. */
  drain(releasable: (ix: number) => boolean): OutboundFrame[] {
    const frames: OutboundFrame[] = []
    const sendBuffer = this.sendBuffer
    // Send only the newest WINDOW and MSG_WINDOW for each channel.
    const newestLimit = new Map<number, BufferedFrame>()
    for (const entry of sendBuffer) {
      const key = limitKey(entry)
      if (key !== null) newestLimit.set(key, entry)
    }
    const { transport } = this.owner
    let ahead = 0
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
      if (seq !== undefined) {
        if (this.waiting.lane(channelIx) !== undefined || !transport.takes(channelIx, frame.byteLength, ahead)) {
          this.waitForHeadroom({ ...entry, seq })
          continue
        }
        ahead += frame.byteLength
        this.channels.get(channelIx)?.replay.push(seq, frame, kind, ++this.handed)
      }
      frames.push({ kind, frame, released: true, receivedAt })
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
    for (const { channelIx } of this.waiting) ixes.add(channelIx)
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
    this.waiting.dropFrom(ix, 'start')
    this.owner.transport.dropQueued(ix)
  }

  clear(): void {
    this.sendBuffer = []
    this.awaitedPrefix = 0
    this.waiting.clear()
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
    if (record === undefined || record.awaited) return false
    return this.owner.sendsOpen || this.owner.takesLive(record)
  }

  /** Sends what waits that may go now, in order: at an attachment, once a frame that held the rest back went, and once
   *  headroom returns. */
  sendRunnable(): void {
    if (this.idle || (!this.owner.sendsOpen && !this.owner.liveWire)) return
    this.sendWaiting()
    const { transport } = this.owner
    for (const frame of this.drain(this.isRunnable)) transport.sendFrame(frame)
  }

  private waitForHeadroom(entry: HeldFrame): void {
    this.waiting.push(entry, entry.channelIx)
  }

  /** Whether a frame blocks later frames during RECONCILE on an active wire. */
  private holdsBack(ix: number): boolean {
    if (this.owner.sendsOpen || !this.owner.liveWire) return false
    const record = this.channels.get(ix)
    return record !== undefined && !record.awaited && !this.owner.takesLive(record)
  }

  /** Move what waits for the transport to the front of the buffer when the wire stops accepting frames, each channel's
   *  in order. */
  onWireDisconnected(): void {
    if (this.waiting.size === 0) return
    this.sendBuffer = [...this.waiting.clear(), ...this.sendBuffer]
    this.awaitedPrefix = 0
  }
}
