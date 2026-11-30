export { ServerHeadroom }

import {
  WIRE_PIECES_ACK_BYTES,
  WIRE_PIECES_ACK_GAP_MS,
  WIRE_SEND_AHEAD_MIN_BYTES,
  WIRE_SEND_AHEAD_ROUND_TRIPS,
} from '../../constants.js'
import { channelMemory } from '../../channel/server/channelMemory.js'
import { DrainRate } from '../DrainRate.js'
import { PieceRate } from '../PieceRate.js'
import { PieceSender, acknowledges, type PieceSenderOwner, type PieceSocket } from '../pieces.js'
import { encode, type PiecesAck } from '../../wire/frame.js'
import { LossyCarrier, type LossyPath } from '../LossyCarrier.js'
import {
  countWaitingPublishes,
  droppingFrom,
  droppingLossy,
  droppingPublishes,
  type WireQueue,
} from './waitingPublishes.js'
import { Fifo } from '../../../utils/Fifo.js'
import { unrefTimer } from '../../../utils/unrefTimer.js'

/** How long a wire waiting for copy room waits for its page's word before it asks. */
const WIRE_ASK_AFTER_MS = WIRE_PIECES_ACK_GAP_MS / 5

/** The path to the page holds what `headroom` allows; the rest waits in its sender. */
class ServerHeadroom implements PieceSenderOwner, WireQueue, LossyPath {
  /** Sends every frame the WebSocket carries. */
  readonly sender: PieceSender
  /** Paces the wire's lossy sends to what its page takes. */
  readonly carrier: LossyCarrier = new LossyCarrier(this)
  private readonly socket: PieceSocket
  /** The rate the page takes data at, as acknowledgements measure it. */
  private readonly drain = new DrainRate()
  /** The least time from data handed to the acknowledgement that covered it, `Infinity` before one. */
  private leastRtt = Number.POSITIVE_INFINITY
  /** The data handed and not covered by an acknowledgement: where it ends, of all the sender handed, and when. */
  private readonly sent = new Fifo<{ end: number; at: number }>()
  /** Ranges whose acknowledgement spans may include time spent waiting on the app. */
  private readonly appLimited = new Fifo<{ start: number; end: number }>()
  private lastAppLimited: { start: number; end: number } | null = null
  /** Whether the sender is sending what waited for headroom (`sendWaiting`), and whether it handed data of it yet. */
  private release: 'none' | 'started' | 'handedData' = 'none'
  /** Bytes handed since the newest data: an in-order socket holding no more holds none of it, bar what is carried. */
  private handedSinceData = 0
  /** What the path holds of what the sender handed, as of `inPathAt`: the rate drains it. */
  private inPath = 0
  private inPathAt = 0
  /** Looks again for copy room, which another wire's page may free, or for the window the rate drains. */
  private paceTimer: ReturnType<typeof setTimeout> | null = null
  /** Asks for the page's word once a wire waiting for copy room has heard nothing for a while. */
  private askTimer: ReturnType<typeof setTimeout> | null = null
  /** The copies handed and not covered by an acknowledgement: where each ends, of all the sender handed. */
  private readonly copied = new Fifo<{ end: number; bytes: number }>()
  /** Waits for an acknowledgement, a heartbeat, or room for copies, which it looks for on its own timer. */
  private awaitsCopyRoom = false
  /** What was handed when the page was last asked what it took, the request included: open till the page took it. */
  private askedUpTo = 0
  /** When the open ask went, null when none is open. */
  private askedAt: number | null = null

  constructor({ socket, pingInterval }: { socket: PieceSocket; pingInterval: number }) {
    this.socket = socket
    this.sender = new PieceSender({
      socket,
      pingInterval,
      pieceRate: new PieceRate(),
      cuts: 'whole',
      lanes: true,
      owner: this,
    })
  }

  /** `LossyPath`: the page acknowledges within the pieces' ack gap, as the socket carries both ways at once. */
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

  /** Sends `frame`, sent at `at`, through the sender. */
  send(frame: Uint8Array<ArrayBuffer>, at = performance.now()): void {
    this.sender.send(frame, this.headroom(at))
    this.pace()
  }

  /** The headroom at `at` for gathering a publish while no copy-room receipt request is scheduled. */
  gatherRoom(bytes: number, at: number): number | undefined {
    if (this.askTimer !== null) return
    const room = this.headroom(at)
    return this.sender.canGatherPublish(bytes, room) ? room : undefined
  }

  waitingPublishes(ix: number): number {
    return countWaitingPublishes(this.sender.waitingFrames, ix)
  }

  dropWaitingPublishes(ix: number, keep: number, upTo?: number): void {
    this.sender.dropWaiting(droppingPublishes(ix, keep, upTo))
  }

  dropWaitingFrom(ix: number, from: 'publish' | 'start'): void {
    this.sender.dropWaiting(droppingFrom(ix, from))
  }

  dropUngiven(ix: number): number {
    const cut = droppingLossy(ix)
    this.sender.dropUngiven(cut.drops)
    return cut.count()
  }

  /** What the path takes at `at` past what it holds. Unmeasured, the kernel's TCP paces what the app hands. */
  headroom(at = performance.now()): number {
    return this.window() - this.pathHolds(at)
  }

  /** `PieceSenderOwner`: the most data the path may hold: what the page takes in `WIRE_SEND_AHEAD_ROUND_TRIPS` least
   *  round trips. */
  window(): number {
    const rate = this.drain.rate
    if (rate === 0 || this.leastRtt === Number.POSITIVE_INFINITY) return Number.POSITIVE_INFINITY
    return Math.max(WIRE_SEND_AHEAD_MIN_BYTES, WIRE_SEND_AHEAD_ROUND_TRIPS * rate * this.leastRtt)
  }

  /** What the path holds at `now`, as the rate drained it since `inPathAt`. */
  private pathHolds(now: number): number {
    return Math.max(0, this.inPath - this.drain.rate * (now - this.inPathAt))
  }

  /** `PieceSenderOwner`: the path holds `bytes`. Only the first piece of a burst can follow an app idle gap. */
  handed(bytes: number, data: boolean, copied: boolean, firstBytes = bytes): void {
    const now = performance.now()
    this.inPath = this.pathHolds(now) + bytes
    this.inPathAt = now
    if (copied) {
      this.copied.push({ end: this.sender.transmittedBytes, bytes })
      channelMemory.addWireCopies(bytes)
    }
    if (!data) {
      this.handedSinceData += bytes
      return
    }
    const end = this.sender.transmittedBytes
    // Before measuring the path, the first send in a release may have waited for a probe or for copy room.
    const { release } = this
    let pathHeld: boolean
    if (this.drain.rate > 0) {
      pathHeld = release !== 'none' || this.sender.dataWaits
    } else {
      pathHeld = release === 'handedData'
    }
    if (release !== 'none') this.release = 'handedData'
    if (!pathHeld && this.socket.bufferedAmount <= this.handedSinceData) {
      const start = end - bytes
      this.markAppLimited(start, start + firstBytes)
    }
    this.handedSinceData = 0
    if (acknowledges(bytes)) this.sent.push({ end, at: now })
  }

  private markAppLimited(start: number, end: number): void {
    // Control bytes between two app-limited sends have no arrival time of their own.
    if (this.lastAppLimited !== null && start - this.handedSinceData <= this.lastAppLimited.end) {
      this.lastAppLimited.end = end
      return
    }
    const range = { start, end }
    this.appLimited.push(range)
    this.lastAppLimited = range
  }

  /** `PieceSenderOwner`: the most copies this wire may hold once its page took all it handed. */
  copyAllowance(): number {
    return channelMemory.hasCopyRoom() ? Number.POSITIVE_INFINITY : WIRE_SEND_AHEAD_MIN_BYTES
  }

  /** `PieceSenderOwner`: the bytes the sender can copy without waiting for another receipt. */
  copyRoom(): number {
    if (channelMemory.hasCopyRoom()) return Number.POSITIVE_INFINITY
    const { transmittedBytes, confirmedBytes, ungivenBytes } = this.sender
    const room = WIRE_SEND_AHEAD_MIN_BYTES - (transmittedBytes - confirmedBytes) - ungivenBytes
    return room < WIRE_PIECES_ACK_BYTES ? 0 : room
  }

  /** A send needs more copy room. Wait for a receipt or a chance to try again. */
  waitForCopyRoom(): void {
    this.awaitsCopyRoom = true
  }

  /** Takes a heartbeat (see `PieceSender.heartbeat`), which an acknowledgement's lost tail waits for. */
  heartbeat(bytes: number, at: number): boolean {
    if (!this.sender.heartbeat(bytes, at)) return false
    this.heard()
    this.measureAnswer()
    this.releaseCopies(this.sender.heartbeatBytes)
    this.mergeConfirmedAppLimited()
    // A page taking small frames says what it took mostly here, in the frames it sends anyway.
    if (this.awaitsCopyRoom || this.drain.rate === 0) this.sendWaiting()
    return true
  }

  /** Merge ranges already covered by a heartbeat because later acknowledgements cover them together. */
  private mergeConfirmedAppLimited(): void {
    let first = this.dropAppLimited(this.sender.acknowledgedBytes)
    if (first === undefined) return
    for (let next = this.appLimited.at(1); next !== undefined && next.end <= this.sender.heartbeatBytes; ) {
      next.start = first.start
      this.appLimited.shift()
      first = next
      next = this.appLimited.at(1)
    }
  }

  /** Drops the ranges that end by `bytes`, and returns the first left. */
  private dropAppLimited(bytes: number): { start: number; end: number } | undefined {
    let first = this.appLimited.peek()
    while (first !== undefined && first.end <= bytes) {
      this.appLimited.shift()
      if (first === this.lastAppLimited) this.lastAppLimited = null
      first = this.appLimited.peek()
    }
    return first
  }

  /** The page took `bytes` of all the sender handed. */
  private releaseCopies(bytes: number): void {
    let released = 0
    for (let copy = this.copied.peek(); copy !== undefined && copy.end <= bytes; copy = this.copied.peek()) {
      released += copy.bytes
      this.copied.shift()
    }
    if (released > 0) channelMemory.dropWireCopies(released)
  }

  /** Takes a PIECES_ACK (see `PieceSender.acknowledged`), then sends what the freed headroom allows. */
  acknowledged(ack: PiecesAck): boolean {
    const before = this.sender.acknowledgedBytes
    if (!this.sender.acknowledged(ack)) return false
    this.heard()
    this.measureAnswer()
    const spanMs = ack.spanUs / 1000
    // When the newest data the acknowledgement covers arrived, on this clock.
    const arrived = this.sender.arrivedAt
    const acknowledged = this.sender.acknowledgedBytes
    let newest: { end: number; at: number } | undefined
    while (this.sent.length > 0 && this.sent.peek()!.end <= acknowledged) newest = this.sent.shift()
    if (newest !== undefined) this.leastRtt = Math.min(this.leastRtt, arrived - newest.at)
    // Only measure spans that ran without waiting for the app.
    const limited = this.dropAppLimited(before)
    if (limited !== undefined && limited.start < acknowledged) this.drain.dropSpan()
    else this.drain.spanned(acknowledged - before, spanMs)
    // The path holds what the page hasn't acknowledged, less what the rate drained since that data arrived.
    const now = performance.now()
    this.inPath = Math.max(
      0,
      this.sender.transmittedBytes - acknowledged - this.drain.rate * Math.max(0, now - arrived),
    )
    this.inPathAt = now
    this.releaseCopies(acknowledged)
    this.sendWaiting()
    return true
  }

  /** The page said what it took: the window it frees is the one to ask about, if it blocks again. */
  private heard(): void {
    if (this.askTimer !== null) clearTimeout(this.askTimer)
    this.askTimer = null
  }

  private readonly askNow = (): void => {
    this.askTimer = null
    if (this.sender.dataWaits) this.askForReport()
  }

  private askForReport(): void {
    const { confirmedBytes, transmittedBytes } = this.sender
    if (confirmedBytes < this.askedUpTo || confirmedBytes >= transmittedBytes) return
    this.askedAt = performance.now()
    this.sender.send(encode.piecesAckReq(), 0)
    this.sender.flush()
    // Both ends count the request: a report the page sent before it read the request doesn't cover it.
    this.askedUpTo = this.sender.transmittedBytes
  }

  /** The page answers an ask at once: a round trip where small frames give acknowledgements none. */
  private measureAnswer(): void {
    if (this.askedAt === null || this.sender.confirmedBytes < this.askedUpTo) return
    this.leastRtt = Math.min(this.leastRtt, performance.now() - this.askedAt)
    this.askedAt = null
  }

  /** The socket closed: pacing stops, and nothing more is handed to it. */
  close(): void {
    this.heard()
    if (this.paceTimer !== null) clearTimeout(this.paceTimer)
    this.paceTimer = null
    this.sender.close()
    this.carrier.close()
    this.releaseCopies(Number.POSITIVE_INFINITY)
    while (this.appLimited.length > 0) this.appLimited.shift()
    this.lastAppLimited = null
  }

  /** Sends what waits for headroom, as far as the headroom goes now. */
  private readonly sendWaiting = (): void => {
    this.awaitsCopyRoom = false
    if (this.sender.dataWaits) {
      this.release = 'started'
      this.sender.sendWaiting(this.headroom())
      this.release = 'none'
    }
    this.pace()
    // A lossy value can wait for its channel's frames to leave even with nothing else waiting.
    this.carrier.turn()
  }

  /** While data waits, looks again for copy room, or once the rate drained what the path holds past its window. */
  private pace(): void {
    const { waitingBytes, acknowledgedBytes, awaitsProbe } = this.sender
    if (waitingBytes === 0 || awaitsProbe) return
    if (this.awaitsCopyRoom) {
      // Asks the page soon, unless it says first: copy room would otherwise wait out its acknowledgement gap.
      if (this.askTimer === null) this.askTimer = unrefTimer(setTimeout(this.askNow, WIRE_ASK_AFTER_MS))
      // Another wire freeing room can't wake this one: on a Durable Object its socket is out of that wire's reach.
      if (acknowledgedBytes > 0 && this.paceTimer === null)
        this.paceTimer = unrefTimer(setTimeout(this.lookAgain, WIRE_PIECES_ACK_GAP_MS))
      return
    }
    if (this.drain.rate === 0 || this.paceTimer !== null) return
    // What waits goes once the rate drained the path to what it needs: looking sooner finds nothing to send.
    const needed = Number.isFinite(this.sender.headroomNeeded) ? this.sender.headroomNeeded : 0
    this.paceTimer = unrefTimer(setTimeout(this.lookAgain, Math.max(1, (needed - this.headroom()) / this.drain.rate)))
  }

  private readonly lookAgain = (): void => {
    this.paceTimer = null
    this.sendWaiting()
  }
}
