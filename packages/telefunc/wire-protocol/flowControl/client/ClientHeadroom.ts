export { ClientHeadroom }
export type { ClientHeadroomOwner }

import {
  CREDIT_WINDOW_MAX_BYTES,
  WIRE_PIECES_ACK_BYTES,
  WIRE_PIECES_ACK_GAP_MS,
  WIRE_QUEUE_DELAY_MS,
  WIRE_SEND_AHEAD_MIN_BYTES,
} from '../../constants.js'
import { PieceSender, type PieceReceiverOwner, type PieceSocket, type PieceSenderOwner } from '../pieces.js'
import type { Uplink } from './Uplink.js'
import type { Downlink } from './Downlink.js'
import { encode, type PiecesAck } from '../../wire/frame.js'
import { LossyCarrier, type LossyPath } from '../LossyCarrier.js'
import { readTag } from '../../wire/header.js'
import { isSequencedTag } from '../../wire/tags.js'
import { unrefTimer } from '../../../utils/unrefTimer.js'

/** The WebSocket transport a page's headroom belongs to. */
interface ClientHeadroomOwner {
  /** The pacing timer found the uplink drained some of what it held. */
  onHeadroom(headroom: ClientHeadroom): void
}

type ClientHeadroomOptions = {
  socket: PieceSocket
  pingInterval: number
  uplink: Uplink
  downlink: Downlink
  owner: ClientHeadroomOwner
}

/** Caps the data a page lets its WebSocket's queues hold, so the page's window refreshes don't wait long behind it. */
class ClientHeadroom implements PieceSenderOwner, PieceReceiverOwner, LossyPath {
  /** Sends every frame the WebSocket carries. */
  readonly sender: PieceSender
  /** Paces the wire's lossy sends to what its server takes. */
  readonly carrier: LossyCarrier = new LossyCarrier(this)
  private readonly uplink: Uplink
  private readonly downlink: Downlink
  private readonly owner: ClientHeadroomOwner
  private lateMs = 0
  private lateAt = 0
  /** The pacing timer, and when it is due. */
  private paceWait: { timer: ReturnType<typeof setTimeout>; due: number } | null = null

  constructor({ socket, pingInterval, uplink, downlink, owner }: ClientHeadroomOptions) {
    this.uplink = uplink
    this.downlink = downlink
    this.owner = owner
    this.sender = new PieceSender({
      socket,
      pingInterval,
      pieceRate: uplink.pieceRate,
      cuts: 'cut',
      owner: this,
    })
  }

  /** Sends `frame` through the sender. */
  send(frame: Uint8Array<ArrayBuffer>): void {
    if (isSequencedTag(readTag(frame))) {
      this.sender.send(frame, this.sender.dataWaits ? 0 : this.headroom())
      return this.pace()
    }
    // What the frame waits behind, read before it is handed: once handed, the uplink holds it too.
    const wait = this.uplink.waitNow()
    this.sender.send(frame, 0)
    this.uplink.noteWait(wait)
  }

  /** `LossyPath`: the server acknowledges within the pieces' ack gap, as the socket carries both ways at once. */
  ackGapMs(): number {
    return WIRE_PIECES_ACK_GAP_MS
  }

  /** `LossyPath` */
  get transmittedBytes(): number {
    return this.sender.transmittedBytes
  }

  /** `LossyPath` */
  get reservedBytes(): number {
    return this.sender.ungivenBytes + this.sender.waitingBytes
  }

  /** `LossyPath` */
  get confirmedBytes(): number {
    return this.sender.confirmedBytes
  }

  /** `LossyPath` */
  ask(lane: number | null): void {
    this.sender.ask(encode.receiptReq(), lane)
  }

  /** `LossyPath` */
  idlesBetweenBatches(): boolean {
    return false
  }

  /** `LossyPath`: a value goes to the socket as it is granted. */
  grantRoom(): number {
    return Infinity
  }

  /** `LossyPath` */
  roomWanted(): void {}

  /** `PieceSenderOwner` */
  askHanded(): void {
    this.carrier.askHanded(performance.now())
  }

  /** `PieceReceiverOwner`: the wire's receiver sends its acknowledgements through this sender, past the headroom. */
  sendAck(frame: Uint8Array<ArrayBuffer>): void {
    this.sender.send(frame, 0)
  }

  carryAck(take: () => Uint8Array<ArrayBuffer> | null): void {
    this.sender.carry(take)
  }

  /** Sends what waits in the sender, as far as the headroom goes now. */
  sendWaiting(): void {
    if (this.sender.dataWaits) this.sender.sendWaiting(this.headroom())
  }

  /** The bytes the uplink drains in `WIRE_QUEUE_DELAY_MS`: at least `WIRE_SEND_AHEAD_MIN_BYTES`, at most a window. */
  private get allowance(): number {
    return Math.min(
      CREDIT_WINDOW_MAX_BYTES,
      Math.max(WIRE_SEND_AHEAD_MIN_BYTES, this.uplink.drain.rate * WIRE_QUEUE_DELAY_MS),
    )
  }

  /** The headroom past what the sender handed the socket. */
  headroom(): number {
    return this.headroomPast(this.sender.transmittedBytes)
  }

  /** The headroom past everything given to the sender, waiting frames included: none once used up or data waits. */
  headroomPastSent(): number {
    return this.headroomPast(this.sender.sentBytes)
  }

  /** The socket closed: pacing stops, and nothing more is handed to it. */
  close(): void {
    if (this.paceWait !== null) clearTimeout(this.paceWait.timer)
    this.paceWait = null
    this.sender.close()
    this.carrier.close()
  }

  /** A message arrived. If the pacing timer is overdue, it looks now: a hidden tab throttles timers, not messages. */
  received(): void {
    const { paceWait } = this
    if (paceWait === null || performance.now() < paceWait.due) return
    clearTimeout(paceWait.timer)
    this.lookAgain()
  }

  /** Takes a PIECES_ACK (see `PieceSender.acknowledged`), then sends what the freed headroom allows. */
  acknowledged(ack: PiecesAck): boolean {
    const before = this.sender.acknowledgedBytes
    if (!this.sender.acknowledged(ack)) return false
    const acknowledged = this.sender.acknowledgedBytes
    const newly = acknowledged - before
    const spanMs = ack.spanUs / 1000
    const now = performance.now()
    const { lastBack, leastBack } = this.sender
    this.lateMs = Math.max(lastBack - leastBack, this.lateMs - (now - this.lateAt))
    this.lateAt = now
    this.uplink.arrived(newly, spanMs)
    this.uplink.acknowledged(this.sender.transmittedBytes - acknowledged)
    this.sendWaiting()
    this.pace()
    return true
  }

  /** The allowance less what is still in flight, counting `sent` bytes as sent. */
  private headroomPast(sent: number): number {
    const unacknowledged = sent - this.sender.acknowledgedBytes
    const waiting = Math.min(unacknowledged, this.uplink.inUplink() + sent - this.sender.transmittedBytes)
    // Unarrived: what neither an ack nor the newest heartbeat says the server took, less what crosses while late.
    const late = Math.max(this.lateMs, this.downlink.peerQueueWait())
    const untaken = sent - this.sender.confirmedBytes
    const unarrived = untaken - this.uplink.uplinkRate() * late
    return this.allowance - Math.max(waiting, unarrived)
  }

  /** With no headroom and data in the uplink, looks again once the uplink should have carried what the server
   *  acknowledges at once (`WIRE_PIECES_ACK_BYTES`), or all it holds. */
  private pace(): void {
    const drainRate = this.uplink.drain.rate
    if (drainRate === 0 || this.headroomPastSent() > 0 || this.paceWait !== null) return
    const queued = this.uplink.inUplink()
    if (queued === 0) return
    const ms = Math.max(1, Math.min(queued, WIRE_PIECES_ACK_BYTES) / drainRate)
    const due = performance.now() + ms
    this.paceWait = { timer: unrefTimer(setTimeout(this.lookAgain, ms)), due }
  }

  private readonly lookAgain = (): void => {
    this.paceWait = null
    this.owner.onHeadroom(this)
    this.pace()
  }

  /** `PieceSenderOwner`: notes `bytes` the sender handed the socket. */
  handed(bytes: number): void {
    this.uplink.handed(bytes)
  }
}
