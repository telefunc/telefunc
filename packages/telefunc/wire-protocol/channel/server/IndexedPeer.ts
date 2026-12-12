export { IndexedPeer }
export type { PeerSender }

import { ACK_STATUS, encode } from '../../wire/frame.js'
import type { AckResultStatus, SequencedEncoder } from '../../wire/frame.js'
import { PublishBody } from './channelMemory.js'
import type { Dropped, ServerReplay } from './ServerReplay.js'
import type { Urgency } from '../../flowControl/credit.js'
import type { WireQueue } from '../../flowControl/WireMux.js'
import type { Ingress } from '../../flowControl/Ingress.js'

interface PeerSender extends WireQueue {
  send(frame: Uint8Array): void
  sendPublish(index: number, seq: number, body: Uint8Array<ArrayBuffer>): void
  /** Sends `frame` in the next message the wire sends, where it can carry one (see `SocketSender.carry`). */
  carry(frame: Uint8Array): void
  /** In ms, how long a frame that rides waits at most for the next message down (see `CreditOwner.rideMs`). */
  rideMs(): number
  /** Bytes the wire holds for the peer, not yet written out; `undefined` where the runtime can't tell. */
  bufferedAmount(): number | undefined
  /** What the page owes the sender: its channels' grants ride its RECEIPTs. */
  readonly ingress: Ingress
  /** Whether channel `ix`'s next lossy value goes on the wire now (see `LossyStream`). */
  lossyTakes(ix: number, bytes: number): boolean
  /** Whether lossy values of `bytes`, the oldest waiting since `oldestAt`, fall behind the path (see `LossyStream`). */
  lossyFallsBehind(bytes: number, oldestAt: number, now: number): boolean
  /** Calls `wake` once the path took more. */
  wakeOnRoom(wake: () => void): void
  /** Channel `ix`'s credit ran out on `axes`: its next RECEIPT_REQ says so. */
  demand(ix: number, axes: number): void
  /** Ends the wire, as a frame that breaks the protocol does. */
  terminate(): void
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

  /** The channel owes the page its grant, which `limits` reads as the wire's RECEIPT goes; `lastSeq` is the last seq
   *  the server has of what the page sent on it. */
  grant(limits: () => { byteLimit: number; msgLimit: number; lastSeq: number }, urgency: Urgency): void {
    const ix = this.index
    this.sender.ingress.grant(ix, () => ({ ix, ...limits() }), urgency)
  }

  /** The channel's credit ran out on `axes`: the wire's next RECEIPT_REQ says so. */
  demand(axes: number): void {
    this.sender.demand(this.index, axes)
  }

  /** The channel left the wire: it owes no grant on it. */
  forget(): void {
    this.sender.ingress.forget(this.index)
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

  /** Takes the publishes no wire has taken back from the replay and the wire's queue. */
  dropUnhanded(): Dropped {
    return this.offWire(this.replay.dropNewestPublishes(this.unhanded()))
  }

  /** As `dropUnhanded`, of those only the ones sent after the channel's last frame. */
  dropReplaceable(): Dropped {
    return this.offWire(this.replay.dropNewestPublishes(this.replay.sinceFrame(this.unhanded())))
  }

  /** As `dropUnhanded`, of those only the lossy ones of `stream` that a newer one of it takes the place of. */
  dropReplaceableOf(stream: string): Dropped {
    return this.offWire(this.replay.dropReplaceableOf(stream, this.unhanded()))
  }

  /** As `dropReplaceableOf`, those the wire took included: its page reads them there, or skips them on a reconnect. */
  dropSupersededOf(stream: string): Dropped {
    return this.offWire(this.replay.dropReplaceableOf(stream, Number.POSITIVE_INFINITY))
  }

  /** As `dropUnhanded`, of those only the lossy ones, of every stream or only of `stream`, that a newer one of their
   *  stream made stale. */
  dropStaleLossy(stream?: string): Dropped {
    return this.offWire(this.replay.dropStaleLossy(this.unhanded(), stream))
  }

  /** As `dropStaleLossy`, of every stream, those the wire took included: its page reads them there, or skips them on a
   *  reconnect. */
  dropStale(): Dropped {
    return this.offWire(this.replay.dropStaleLossy(Number.POSITIVE_INFINITY))
  }

  /** As `dropUnhanded`, of those only the lossy ones its page isn't owed. */
  dropUnhandedLossy(): Dropped {
    return this.offWire(this.replay.dropLossy(this.unhanded()))
  }

  private offWire(dropped: Dropped): Dropped {
    if (dropped.seqs.length > 0) this.sender.dropWaitingPublishes(this.index, dropped.seqs)
    return dropped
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
