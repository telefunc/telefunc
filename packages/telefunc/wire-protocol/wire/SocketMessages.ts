export { SocketSender }
export type { MessageSocket, SocketSenderOwner }

import {
  WIRE_GATHER_BYTES,
  WIRE_MARK_GAP_MS,
  CHANNEL_PING_INTERVAL_MS,
  WIRE_PIECE_MAX_BYTES,
  WIRE_PIECE_MIN_BYTES,
  WIRE_TURN_MS,
} from '../constants.js'
import { PathEstimate, countsFrontier } from '../flowControl/PathEstimate.js'
import { FIN_LANE, WireMux, lossyOf, type Turn, type WireQueue } from '../flowControl/WireMux.js'
import { encode, lengthBytes, writeMessageFrame, type Receipt } from './frame.js'
import { PIECE_HEADER_BYTES, pieceRoute } from './fragments.js'
import { readTag, readU16, readU32, SEQ_OFFSET } from './header.js'
import { TAG, isPublishBody, isSequencedTag } from './tags.js'
import { unrefTimer } from '../../utils/unrefTimer.js'

/** The socket a sender hands its messages to: a page's `WebSocket`, a server wire's transport. */
interface MessageSocket {
  send(message: Uint8Array<ArrayBuffer>): void
  /** Whether it keeps a copy of each message: a frame it holds is then no longer the sender's own bytes. */
  readonly copiesOnSend?: boolean
}

/** What a sender's copies count against: a server's ledger. */
interface SocketSenderOwner {
  /** The bytes of copies the socket may hold now. */
  copyRoom?(): number
  /** The socket holds `bytes` of copies, till a receipt says the peer read past `end`. */
  copied?(bytes: number, end: number): void
  /** A receipt freed room: what waits elsewhere for it may go (`takes`). */
  onRoom?(): void
}

type SocketSenderOptions = {
  socket: MessageSocket
  owner?: SocketSenderOwner
  pingInterval: number
  gathersData: boolean
}

/** Sends one WebSocket's frames, each way the same. The small frames one task sends go in one message, with at most
 *  one data frame on a page; a frame larger than a turn allows goes in PIECEs, one per message, between which the
 *  wire's control and other channels' turns go. What the path has no room for waits in its channel's lane (`WireMux`)
 *  for a receipt, so that one channel's backlog holds up no other's. A publish's shared body goes untouched: whole
 *  right behind its PUBLISH_TO, or in pieces each a PIECE descriptor and then a message of the body's own bytes. */
class SocketSender implements WireQueue {
  readonly path = new PathEstimate()
  private readonly socket: MessageSocket
  private readonly owner: SocketSenderOwner
  private readonly copiesOnSend: boolean
  /** What waits for room, a lane per channel; a lane's head may be under way, in pieces. */
  private readonly mux = new WireMux({ frameOf: (frame: Uint8Array<ArrayBuffer>) => frame })
  /** The frames this task gathered, until they go to the socket in one message, and whether they hold data, or a frame
   *  that goes at once. */
  private readonly gathered: Uint8Array<ArrayBuffer>[] = []
  private gatheredBytes = 0
  private gatheredKind: 'none' | 'data' | 'atOnce' = 'none'
  /** Whether a message gathers several data frames: a page's holds one. */
  private readonly gathersData: boolean
  /** What returns the frames that ride in the next message handed to the socket (see `carry`). */
  private readonly carried: (() => Uint8Array<ArrayBuffer> | null)[] = []
  private endQueued = false
  /** Looks again while data waits: once the path drained a piece's worth, or for copy room another wire freed. */
  private timer: ReturnType<typeof setTimeout> | null = null
  /** The wire's ping interval: a frame that crosses within it at the measured rate goes whole. */
  private pingInterval: number
  private closed = false

  constructor({ socket, owner = {}, pingInterval, gathersData }: SocketSenderOptions) {
    this.socket = socket
    this.owner = owner
    this.copiesOnSend = socket.copiesOnSend === true
    this.pingInterval = pingInterval
    this.gathersData = gathersData
  }

  setPingInterval(ms: number): void {
    this.pingInterval = ms
  }

  /** The bytes waiting for room. */
  get waitingBytes(): number {
    return this.mux.waitingBytes
  }

  /** The bytes of the frames sent that have not reached the socket yet. */
  get unhandedBytes(): number {
    return this.waitingBytes + this.gatheredBytes
  }

  /** Whether data waits for room. */
  get dataWaits(): boolean {
    return this.mux.size > 0
  }

  /** Whether channel `ix`'s next data frame goes now, `ahead` bytes of data going before it: into its lane where that
   *  is empty, so that it takes its turn between the pieces of the other lanes' frames, else where the path has room. */
  takes(ix: number, ahead: number): boolean {
    return !this.mux.lane(ix)?.length || this.path.room() - ahead - this.waitingBytes > 0
  }

  /** A value waits outside it for the path's room: a mark goes now unless one is in flight, as only a receipt frees
   *  room. */
  waitsForRoom(): void {
    const now = performance.now()
    if (this.path.marksDue(now, true)) this.gather(this.path.mark(now), false)
  }

  /** Puts the frame `frame()` returns at that time, if any, ahead of the next message handed to the socket. */
  carry(frame: () => Uint8Array<ArrayBuffer> | null): void {
    this.carried.push(frame)
  }

  /** Sends `frame`: the wire's own at once, data as its lane and the path's room allow. */
  send(frame: Uint8Array<ArrayBuffer>): void {
    if (this.closed) return
    const tag = readTag(frame)
    if (!isSequencedTag(tag) && tag !== TAG.FIN) return this.sendControl(frame)
    this.mux.push(frame)
    // A publish's head goes only with its body, which follows it at once.
    if (tag !== TAG.PUBLISH_TO) this.release()
  }

  /** A control frame goes now; one past a piece goes in pieces, all now. */
  private sendControl(frame: Uint8Array<ArrayBuffer>): void {
    const { pieceMax } = this
    if (frame.byteLength <= pieceMax) return this.gather(frame, false)
    const route = pieceRoute(frame, null)
    for (let at = 0; at < frame.byteLength; at += pieceMax) {
      const slice = frame.subarray(at, Math.min(frame.byteLength, at + pieceMax))
      this.hand(encode.piece(route.route, route.routeSeq, route.kind, frame.byteLength, slice))
    }
  }

  /** Takes a RECEIPT that arrived at `at`, then sends what the room it freed allows. Returns whether it read more. */
  receipt(receipt: Receipt, at: number): boolean {
    const more = this.path.receipt(receipt, at)
    this.release()
    this.owner.onRoom?.()
    return more
  }

  /** Sends what waits, as far as the room goes, the lanes taking turns. */
  release(): void {
    if (this.closed) return
    this.stopTimer()
    let blocked: 'path' | 'copies' | null = null
    this.mux.turns((lane, units) => {
      const turn = this.serve(lane)
      if (turn !== 'went' && blocked === null && units.length > 0 && lane !== FIN_LANE) blocked = this.blockedBy()
      return turn
    })
    const now = performance.now()
    if (this.path.marksDue(now, blocked !== null)) this.gather(this.path.mark(now), false)
    // What waits for room keeps its busy interval going, however empty the path gets meanwhile.
    this.path.backlogged = blocked !== null && this.dataWaits
    if (!this.path.backlogged) return
    // Data waits: the receipt the mark asks for frees room; meanwhile the path drains it, or another wire frees copies.
    const wait = blocked === 'copies' ? WIRE_MARK_GAP_MS : this.path.drainsIn(WIRE_PIECE_MIN_BYTES)
    if (wait > 0) this.timer = unrefTimer(setTimeout(this.lookAgain, wait))
  }

  private readonly lookAgain = (): void => {
    this.timer = null
    this.release()
    this.owner.onRoom?.()
  }

  private stopTimer(): void {
    if (this.timer !== null) clearTimeout(this.timer)
    this.timer = null
  }

  /** Lane `lane`'s turn: whole frames while they fit the room and a turn's bytes, or one piece of its head. */
  private serve(lane: number): Turn {
    let handed = 0
    for (;;) {
      const turn = this.turnBytes() - handed
      const room = (unit: Uint8Array<ArrayBuffer>) => this.roomFor(unit) - handed
      const handing = this.mux.take(lane, room, { turn, whole: this.wholeUpTo(), pieces: handed === 0 })
      if (handing === null) return handed > 0 ? 'went' : 'passed'
      const { head, body } = handing
      if (!handing.whole) {
        this.handPiece(head, body, handing.unit, handing.at, handing.n)
        return 'went'
      }
      this.handWhole(head, body)
      handed += head.byteLength + (body?.byteLength ?? 0)
    }
  }

  /** What a turn hands one lane at most: a turn's time at the measured rate, a piece before one was measured. */
  private turnBytes(): number {
    const { path } = this
    return path.measured ? Math.max(WIRE_PIECE_MIN_BYTES, path.rate * WIRE_TURN_MS) : this.pieceMax
  }

  /** The most a piece carries, and the most that goes unmarked: what crosses well inside this wire's ping deadline on
   *  the slowest link a wire is kept on. */
  private get pieceMax(): number {
    const share = Math.min(1, this.pingInterval / CHANNEL_PING_INTERVAL_MS)
    return Math.max(WIRE_PIECE_MIN_BYTES, Math.floor(WIRE_PIECE_MAX_BYTES * share))
  }

  /** The largest frame that goes whole: one that crosses within half a ping interval at the measured rate. */
  private wholeUpTo(): number {
    const { path } = this
    return Math.max(this.pieceMax, path.measured ? (path.rate * this.pingInterval) / 2 : 0)
  }

  /** The room for `unit`: the path's, and where it copies, the copy room. A lossy value took the lossy room as it was
   *  committed (`lossyTakes`), and goes whole from then on. */
  private roomFor(unit: Uint8Array<ArrayBuffer>): number {
    const room = this.path.room()
    if (!this.copies(unit)) return room
    return Math.min(room, this.owner.copyRoom?.() ?? Number.POSITIVE_INFINITY)
  }

  /** Whether a lane that passed waits for copy room, or for the path. */
  private blockedBy(): 'path' | 'copies' {
    return this.path.room() > 0 ? 'copies' : 'path'
  }

  /** Whether handing `unit` leaves a copy of it with the socket: a piece of a frame not a publish's body does, and on
   *  some sockets all does. */
  private copies(unit: Uint8Array<ArrayBuffer>): boolean {
    return this.copiesOnSend || (unit.byteLength > this.wholeUpTo() && !isPublishBody(unit[0]))
  }

  /** Hands `head` and its `body`, whole. */
  private handWhole(head: Uint8Array<ArrayBuffer>, body: Uint8Array<ArrayBuffer> | undefined): void {
    this.gather(head, true)
    if (body === undefined) return
    // Every subscriber's wire sends this same body: it goes alone, so no message copies it.
    if (isPublishBody(body[0])) {
      this.flush()
      this.counted(body)
      return this.socket.send(body)
    }
    this.gather(body, true)
  }

  /** Hands the piece of `n` bytes from `at` of `head`'s unit. A publish's shared body goes as its descriptor, then a
   *  message of its own bytes. */
  private handPiece(
    head: Uint8Array<ArrayBuffer>,
    body: Uint8Array<ArrayBuffer> | undefined,
    unit: Uint8Array<ArrayBuffer>,
    at: number,
    n: number,
  ): void {
    const route = pieceRoute(
      unit,
      body === undefined ? null : { index: readU16(head, 1), seq: readU32(head, SEQ_OFFSET) },
    )
    const slice = unit.subarray(at, at + n)
    const end = this.path.sent + PIECE_HEADER_BYTES + n
    if (body !== undefined && isPublishBody(body[0])) {
      this.hand(encode.piece(route.route, route.routeSeq, route.kind, unit.byteLength))
      this.path.handed(n)
      this.socket.send(slice)
      if (this.copiesOnSend) this.owner.copied?.(n, end)
      if (this.path.unmarked >= this.pieceMax) this.gather(this.path.mark(performance.now()), false)
      return
    }
    const piece = encode.piece(route.route, route.routeSeq, route.kind, unit.byteLength, slice)
    this.hand(piece, this.path.unmarked + piece.byteLength >= this.pieceMax)
    this.owner.copied?.(piece.byteLength, end)
  }

  /** Adds `frame` to the message of this task's frames: data behind a frame that goes at once starts a new one, as does
   *  one that would take it past `WIRE_GATHER_BYTES`; a page's message holds one data frame. */
  private gather(frame: Uint8Array<ArrayBuffer>, data: boolean): void {
    const { gatheredKind } = this
    const behind = data && (gatheredKind === 'atOnce' || (gatheredKind === 'data' && !this.gathersData))
    if (behind || this.gatheredBytes + frame.byteLength > WIRE_GATHER_BYTES) this.flush()
    this.takeCarried()
    this.gathered.push(frame)
    this.gatheredBytes += frame.byteLength
    if (!data) this.gatheredKind = 'atOnce'
    else if (this.gatheredKind === 'none') this.gatheredKind = 'data'
    this.counted(frame)
    if (this.copiesOnSend) this.owner.copied?.(frame.byteLength, this.path.sent)
    if (this.endQueued) return
    this.endQueued = true
    queueMicrotask(this.endTask)
  }

  /** As the task ends, what it gathered goes, with a mark where enough went unmarked: control frames as well as data,
   *  so that a large one, a RECONCILE, is confirmed as it arrives. */
  private readonly endTask = (): void => {
    this.endQueued = false
    const now = performance.now()
    if (this.path.marksDue(now, false)) this.gather(this.path.mark(now), false)
    this.flush()
  }

  /** Hands the socket `message` alone, behind what was gathered, the carried frames riding ahead of it. `marked`: a
   *  mark rides behind it, as when a piece leaves a piece's worth unmarked. Its receipt comes back as the piece
   *  arrives, which shows the wire alive to this side however long the frame takes to cross, and times the path. */
  private hand(message: Uint8Array<ArrayBuffer>, marked = false): void {
    this.flush()
    this.takeCarried()
    this.gathered.push(message)
    this.gatheredBytes += message.byteLength
    this.counted(message)
    if (marked) this.gathered.push(this.path.mark(performance.now()))
    this.flush()
  }

  /** Counts `frame` as handed to the path where its receiver counts it. */
  private counted(frame: Uint8Array<ArrayBuffer>): void {
    if (countsFrontier(frame)) this.path.handed(frame.byteLength)
  }

  /** Takes the carried frames, which go in the next message ahead of whatever is sent next. */
  private takeCarried(): void {
    if (this.carried.length === 0) return
    for (const take of this.carried.splice(0)) {
      const frame = take()
      if (frame === null) continue
      this.gathered.push(frame)
      this.gatheredBytes += frame.byteLength
      this.counted(frame)
    }
  }

  /** Hands the socket what it gathered, in one message. */
  flush(): void {
    this.takeCarried()
    const frames = this.gathered
    const [first] = frames
    if (first === undefined || this.closed) return
    let message = first
    if (frames.length > 1) {
      const last = frames.length - 1
      let bytes = 0
      for (const [i, frame] of frames.entries())
        bytes += frame.byteLength + (i < last ? lengthBytes(readTag(frame)) : 0)
      message = new Uint8Array(bytes)
      let at = 0
      for (const [i, frame] of frames.entries()) at = writeMessageFrame(message, at, frame, i < last)
    }
    frames.length = 0
    this.gatheredBytes = 0
    this.gatheredKind = 'none'
    this.socket.send(message)
  }

  /** The socket closed: nothing more is handed to it, not even the frames already gathered or carried for it. */
  close(): void {
    this.closed = true
    this.stopTimer()
    this.gathered.length = 0
    this.carried.length = 0
  }

  waitingPublishes(ix: number): number {
    return this.mux.publishesOf(ix)
  }

  dropWaitingPublishes(ix: number, keep: number, upTo?: number): void {
    this.mux.dropPublishes(ix, keep, upTo)
  }

  dropWaitingFrom(ix: number, from: 'publish' | 'start'): void {
    this.mux.dropFrom(ix, from)
  }

  dropUngiven(ix: number): number {
    const lossy = lossyOf(ix)
    this.dropUngivenWhere(lossy.drops)
    return lossy.count()
  }

  /** Drops matching frames before handing any of their bytes to the socket: those gathered, then those waiting. */
  dropUngivenWhere(drops: (frame: Uint8Array<ArrayBuffer>) => boolean): void {
    // The frames gathered are the last counted: where each ends follows from the path's `sent`.
    let end = this.path.sent
    for (const frame of this.gathered) if (countsFrontier(frame)) end -= frame.byteLength
    const kept = this.gathered.filter((frame) => {
      const units = countsFrontier(frame) ? frame.byteLength : 0
      end += units
      if (!drops(frame)) return true
      // Counted as it was gathered, it never reaches the path, nor do the marks gathered behind it count it.
      this.path.takenBack(units, end)
      end -= units
      this.gatheredBytes -= frame.byteLength
      return false
    })
    this.gathered.splice(0, this.gathered.length, ...kept)
    this.mux.remove(drops)
  }
}
