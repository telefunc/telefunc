export { IndexedPeer }
export type { PeerSender }

import { ACK_STATUS, encode } from '../../wire/frame.js'
import type { AckResultStatus, SequencedEncoder } from '../../wire/frame.js'
import { PublishBody } from './channelMemory.js'
import type { ServerReplay } from './ServerReplay.js'
import type { SendWait } from '../../flowControl/SendWaits.js'
import type { Urgency } from '../../flowControl/credit.js'
import type { WireQueue } from '../../flowControl/server/waitingPublishes.js'
import type { LossyCarrier } from '../../flowControl/LossyCarrier.js'

interface PeerSender extends WireQueue {
  /** How long a lossy page on the wire may leave a publish unconfirmed before it counts as behind, where a confirmation
   *  takes at least `roundTrip` ms: `Infinity` before one was measured. */
  behindAfter(roundTrip: number): number
  send(frame: Uint8Array): void
  /** `at`: when the publish goes, read once for the replay and the wire. */
  sendPublish(index: number, seq: number, body: Uint8Array<ArrayBuffer>, at: number): void
  /** Sends `frame` in the next message the wire sends, where it can carry one (see `PieceSender.carry`). */
  carry(frame: Uint8Array): void
  /** Bytes the wire holds for the peer, not yet written out; `undefined` where the runtime can't tell. */
  bufferedAmount(): number | undefined
  /** The wait the wire reports for the frames that go at once (see `SocketWait`). */
  sendWait(): SendWait
  /** The bytes the wire delivered in the `ms` before the frame it's handling arrived. */
  deliveredBefore(ms: number): number
  /** What paces the wire's lossy sends, on a wire that takes pieces. */
  readonly carrier: LossyCarrier | null
  /** Whether a frame of channel `ix` waits on the wire: for its RECONCILED, or for headroom. */
  channelWaits(ix: number): boolean
}

type IndexedPeerOptions = {
  sender: PeerSender
  index: number
  replay: ServerReplay
  /** The request that opened the wire. */
  request?: Request
}

/** Encodes a channel's frames with its index; a sequenced one joins the replay buffer as it goes to the wire. */
class IndexedPeer {
  readonly sender: PeerSender
  readonly index: number
  readonly request: Request | undefined
  private replay: ServerReplay

  constructor({ sender, index, replay, request }: IndexedPeerOptions) {
    this.sender = sender
    this.index = index
    this.replay = replay
    this.request = request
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
    this.sendBehindHead(seq, new PublishBody(frame))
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
    this.replay.dropNewestPublishes(this.sender.dropUngiven(this.index))
  }

  /** What those of them hold that a newer send of the channel's own takes the place of: the ones sent after the
   *  channel's last frame. */
  replaceableHeld(): number {
    return this.replay.heldByNewestPublishes(this.replay.sinceFrame(this.unhanded()))
  }

  /** Takes the publishes no wire has taken back from the replay and the wire's queue. Returns how many went, and their
   *  bodies' bytes. */
  dropUnhanded(): { units: number; bytes: number } {
    const waiting = this.unhanded()
    return this.drop(waiting, waiting)
  }

  /** As `dropUnhanded`, but the newest. */
  dropUnhandedButNewest(): void {
    const waiting = this.unhanded()
    this.replay.dropBeforeNewestPublish(waiting)
    this.sender.dropWaitingPublishes(this.index, 0, waiting - 1)
  }

  /** As `dropUnhanded`, of those only the ones sent after the channel's last frame. */
  dropReplaceable(): { units: number; bytes: number } {
    const waiting = this.unhanded()
    return this.drop(waiting, this.replay.sinceFrame(waiting))
  }

  private drop(waiting: number, count: number): { units: number; bytes: number } {
    const dropped = this.replay.dropNewestPublishes(count)
    if (dropped.units > 0) this.sender.dropWaitingPublishes(this.index, waiting - dropped.units)
    return dropped
  }

  private sendLimit(frame: Uint8Array, urgency: Urgency): void {
    if (urgency === 'acknowledgement') this.sender.carry(frame)
    else this.sender.send(frame)
  }

  private sendBehindHead(seq: number, body: PublishBody): void {
    const now = performance.now()
    this.replay.pushPublish(seq, this.index, body, now)
    this.sender.sendPublish(this.index, seq, body.frame, now)
  }

  /** Sends `frame` of `seq`, kept to replay, so a frame a dead wire lost goes again. */
  private commit(seq: number, frame: Uint8Array<ArrayBuffer>): void {
    this.replay.push(seq, frame)
    this.sender.send(frame)
  }
}
