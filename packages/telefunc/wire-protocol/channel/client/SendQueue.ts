export { SendQueue }
export type { FrameAt, SendQueueOwner, WireSends }

import { assert, assertUsage } from '../../../utils/assert.js'
import type { ChannelRecord, ChannelTable } from './ChannelTable.js'
import type { ClientChannelTransport, MuxChannel, OutboundFrame, OutboundFrameKind } from './ClientConnection.js'
import { TAG } from '../../wire/tags.js'
import { WireMux } from '../../flowControl/WireMux.js'
import { RoomWakes, type LossyPath } from '../LossyStream.js'

type BufferedFrame = {
  frame: Uint8Array<ArrayBuffer>
  /** The frame retains its kind while queued. */
  kind: OutboundFrameKind
  channelIx: number
  seq?: number
  waitingSince: number
}
type HeldFrame = BufferedFrame & { seq: number }
/** A channel's last frame while it waits: `forHeadroom` for the transport to take it, else held. */
type QueuedLast = { record: ChannelRecord; entry: BufferedFrame; forHeadroom: boolean }
/** Encode a frame with its channel index and sequence number. */
type FrameAt = (record: ChannelRecord, seq: number) => Uint8Array<ArrayBuffer>

/** What the wire takes of the channels' new frames: all of them; while a RECONCILE is out, those of the channels it
 *  has (`live`); or none. */
type WireSends = 'all' | 'live' | 'none'

/** The connection and transport that own the send queue. */
interface SendQueueOwner {
  readonly sends: WireSends
  /** Where `record`'s new frames go now, as `sends` says: to the wire, or held. */
  sendRoute(record: ChannelRecord): 'wire' | 'hold'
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
  /** The channels' lossy values waiting for the wire's path to take more (`LossyStream`). */
  private readonly lossyWakes = new RoomWakes()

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
    if (this.waiting.lane(record.ix) === undefined && transport.takes(record.ix)) {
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
    this.send(record, seq, frame, kind)
    return { seq, byteLength: frame.byteLength }
  }

  /** Sends the frame `frameOf` makes for `channel`, which is still registered, without a seq, or holds it as `send`
   *  does. */
  sendUnsequenced(
    channel: MuxChannel,
    kind: OutboundFrameKind,
    frameOf: (record: ChannelRecord) => Uint8Array<ArrayBuffer>,
  ): void {
    const record = this.channels.of(channel)
    assert(record !== undefined)
    const frame = frameOf(record)
    if (!this.canSendImmediately(record)) {
      this.sendBuffer.push({ frame, kind, channelIx: record.ix, waitingSince: performance.now() })
      return
    }
    this.owner.transport.sendFrame({ kind, frame })
  }

  /** Throws where a frame of `bytes` is larger than the server accepts from `channel`, as its send would: for a send
   *  held before it takes a seq. */
  assertFits(channel: MuxChannel, bytes: number): void {
    const maxFrameBytes = this.owner.maxFrameBytesOf(channel)
    assertUsage(
      bytes <= maxFrameBytes,
      `Channel message too large: ${bytes} bytes encoded, the server accepts ${maxFrameBytes} at most`,
    )
  }

  /** The path `channel`'s lossy values take: null while they can't go on a wire now, for want of one, while sends are
   *  held back, or till the server attaches the channel. */
  lossyPath(channel: MuxChannel): LossyPath | null {
    const record = this.channels.of(channel)
    const { transport } = this.owner
    if (record === undefined || !transport.hasWire() || !this.canSendImmediately(record)) return null
    const { ix } = record
    const { path } = transport.link
    return {
      takes: (bytes) => this.waiting.lane(ix) === undefined && transport.takesLossy(ix, bytes),
      fallsBehind: (bytes, oldestAt, now) => path.fallsBehind(bytes, oldestAt, now),
      wakeOnRoom: (wake) => {
        if (!this.lossyWakes.add(wake, path.lossyWaitMs(performance.now()))) transport.waitsForRoom()
      },
    }
  }

  /** The wire's path took more, or the wire changed: the lossy values waiting may go, or go to the buffer. */
  wakeLossy(): void {
    this.lossyWakes.wakeAll()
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
    const { record, forHeadroom } = queued
    const away = !forHeadroom && (this.owner.reconnecting || record.state.tag === 'pending')
    // Behind by the channel's own oldest frame waiting: other channels' backlogs hold it up no more.
    const oldest = forHeadroom
      ? this.waiting.lane(record.ix)?.peek()
      : this.sendBuffer.find((held) => held.channelIx === record.ix)
    // `queuedLast` found the channel's frame queued there, so the oldest one is there too.
    assert(oldest !== undefined)
    if (!away && !this.isBehind(oldest)) return null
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
    this.assertFits(channel, frame.byteLength)
    return frame
  }

  /** Sends waiting frames while the transport takes them, a frame of each channel in turn, each channel's in order. A
   *  channel the server awaits, or whose next frame the transport doesn't take, passes its turn. A frame that ends the
   *  wire ends the turns (`requeueWaiting`); one sent meanwhile joins its channel's lane. */
  sendWaiting(): void {
    const { transport } = this.owner
    this.waiting.turns((ix, lane) => {
      const record = this.channels.get(ix)
      const held = lane.peek()
      assert(record !== undefined && held !== undefined)
      if (record.awaited || !transport.takes(ix)) return 'passed'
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
    const { transport } = this.owner
    let ahead = 0
    let writeIx = 0
    let behind = false
    for (const entry of sendBuffer) {
      const { frame, kind, channelIx, seq } = entry
      if (behind || !releasable(channelIx)) {
        behind ||= this.channels.isUndeclared(channelIx) || this.holdsBack(channelIx)
        sendBuffer[writeIx++] = entry
        continue
      }
      if (seq !== undefined) {
        if (this.waiting.lane(channelIx) !== undefined || !transport.takes(channelIx, ahead)) {
          this.waitForHeadroom({ ...entry, seq })
          continue
        }
        ahead += frame.byteLength
        this.recordOf(channelIx).replay.push(seq, frame, kind, ++this.handed)
      }
      frames.push({ kind, frame, released: true })
    }
    sendBuffer.length = writeIx
    this.awaitedPrefix = 0
    return frames
  }

  /** The sequenced frames it hasn't handed to the transport, each channel's in order:
   *  what waits for the transport, then what it holds. */
  unhanded(): Uint8Array<ArrayBuffer>[] {
    const frames: Uint8Array<ArrayBuffer>[] = []
    for (const { frame } of this.waiting) frames.push(frame)
    for (const { frame, seq } of this.sendBuffer) {
      if (seq !== undefined) frames.push(frame)
    }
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
    this.lossyWakes.clear()
  }

  /** Whether the page is behind by `entry`, the wire's path falling behind it (`PathEstimate.fallsBehind`): a page with
   *  no wire is. */
  private isBehind({ frame, waitingSince }: BufferedFrame): boolean {
    const { transport } = this.owner
    return !transport.hasWire() || transport.link.path.fallsBehind(frame.byteLength, waitingSince, performance.now())
  }

  /** A live wire takes a channel's frame past only the awaited channels' frames held ahead of it. */
  private canSendImmediately(record: ChannelRecord): boolean {
    if (this.owner.sendRoute(record) === 'hold') return false
    return this.owner.sends === 'all' || !this.scanAwaitedPrefix()
  }

  /** Moves past the awaited channels' frames at the head of the buffer, which block no other channel's; true where
   *  another frame waits ahead. */
  private scanAwaitedPrefix(): boolean {
    const sendBuffer = this.sendBuffer
    for (; this.awaitedPrefix < sendBuffer.length; this.awaitedPrefix++) {
      const entry = sendBuffer[this.awaitedPrefix]
      assert(entry !== undefined)
      if (!this.recordOf(entry.channelIx).awaited) return true
    }
    return false
  }

  private readonly isSendable = (ix: number): boolean => !this.recordOf(ix).awaited

  /** Whether channel `ix` can send a queued frame. */
  private readonly isRunnable = (ix: number): boolean => this.owner.sendRoute(this.recordOf(ix)) === 'wire'

  /** The record of channel `ix`, which has frames queued: releasing a channel drops what it queued. */
  private recordOf(ix: number): ChannelRecord {
    const record = this.channels.get(ix)
    assert(record !== undefined)
    return record
  }

  /** Sends what waits that may go now, in order: at an attachment, once a frame that held the rest back went, and once
   *  headroom returns. */
  sendRunnable(): void {
    if (this.idle || this.owner.sends === 'none') return
    this.sendWaiting()
    const { transport } = this.owner
    for (const frame of this.drain(this.isRunnable)) transport.sendFrame(frame)
  }

  private waitForHeadroom(entry: HeldFrame): void {
    this.waiting.push(entry, entry.channelIx)
  }

  /** Whether a frame blocks later frames during RECONCILE on an active wire. */
  private holdsBack(ix: number): boolean {
    if (this.owner.sends !== 'live') return false
    const record = this.channels.get(ix)
    return record !== undefined && !record.awaited && this.owner.sendRoute(record) === 'hold'
  }

  /** Moves what waits for the transport back to the front of the buffer, each channel's in order. The lossy values
   *  waiting for the path go first, as the wire they waited for may be gone. */
  requeueWaiting(): void {
    this.wakeLossy()
    if (this.waiting.size === 0) return
    this.sendBuffer = [...this.waiting.clear(), ...this.sendBuffer]
    this.awaitedPrefix = 0
  }
}
