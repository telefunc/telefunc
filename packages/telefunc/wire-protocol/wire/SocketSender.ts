export { SocketSender }
export type { MessageSocket, SocketSenderOwner }

import { WIRE_COPY_RETRY_MS, WIRE_GATHER_BYTES } from '../constants.js'
import { PathEstimate, type Sizes } from '../flowControl/PathEstimate.js'
import { countsEarly, countsFrontier } from './carrierBytes.js'
import { WireMux, lossyOf, type Turn, type WireQueue } from '../flowControl/WireMux.js'
import { encode, lengthBytes, writeMessageFrame, type Receipt } from './frame.js'
import { pieceRoute } from './fragments.js'
import { readTag, readU16, readU32, SEQ_OFFSET } from './header.js'
import { TAG, isPublishBody, isSequencedTag } from './tags.js'
import { assertProtocol } from './protocolViolation.js'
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
  onRoom(): void
  /** The receipt this side owes, built as a message forms so that it rides it; null where none
   *  is owed. */
  rider(): Uint8Array<ArrayBuffer> | null
  /** Has `endTask` run as this task ends: the wire's `TaskEnd`. */
  touchTaskEnd(): void
}

type SocketSenderOptions = {
  socket: MessageSocket
  owner: SocketSenderOwner
  pingInterval: number
}

/** A probe's ceiling till the commit: what it may still send of the frames the server holds for the commit, and the
 *  messages past it, in order, with their bytes. */
type Early = {
  left: number
  held: { message: Uint8Array<ArrayBuffer>; allocated: boolean; counted: boolean }[]
  bytes: number
}

/** Sends one WebSocket's frames: a task's small ones in one message, a large one in PIECEs, a
 *  backlog in its lane. */
class SocketSender implements WireQueue {
  readonly path = new PathEstimate()
  private readonly socket: MessageSocket
  private readonly owner: SocketSenderOwner
  private readonly copiesOnSend: boolean
  /** What waits for room, a lane per channel; a lane's head may be under way, in pieces. */
  private readonly mux = new WireMux({ frameOf: (frame: Uint8Array<ArrayBuffer>) => frame })
  /** The frames this task gathered, until they go to the socket in one message, and whether
   *  they hold a frame that goes at once. */
  private readonly gathered: Uint8Array<ArrayBuffer>[] = []
  private gatheredBytes = 0
  private gatheredAtOnce = false
  /** Frames that ride in the next message handed to the socket (see `carry`). */
  private readonly carried: Uint8Array<ArrayBuffer>[] = []
  /** This task gathered frames, which go as it ends. */
  private gatheredInTask = false
  /** Looks again while data waits for copy room another wire frees. */
  private timer: ReturnType<typeof setTimeout> | null = null
  /** The wire's ping interval, which sizes its pieces and the frames that go whole (`PathEstimate.sizes`). */
  private pingInterval: number
  private closed = false
  /** Null but on a page's probe from its seal to the server's COMMITTED (`limitEarly`). */
  private early: Early | null = null

  constructor({ socket, owner, pingInterval }: SocketSenderOptions) {
    this.socket = socket
    this.owner = owner
    this.copiesOnSend = socket.copiesOnSend === true
    this.pingInterval = pingInterval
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
    return this.waitingBytes + this.gatheredBytes + (this.early?.bytes ?? 0)
  }

  /** The socket is a probe the page moved its session to: till the commit, the server holds
   *  what it reads of it, all but the frames it answers at once (`countsEarly`), and takes
   *  `earlyBytes` of it. What would pass that waits, and all that is sent behind it, in order,
   *  but a PING. */
  limitEarly(earlyBytes: number): void {
    this.early = { left: earlyBytes, held: [], bytes: 0 }
  }

  /** The server's COMMITTED: what waited for it goes, and the socket sends as any does from here. */
  liftEarly(): void {
    const { early } = this
    if (this.closed) return
    assertProtocol(early !== null, 'COMMITTED on a WebSocket no upgrade staged')
    this.early = null
    for (const { message, allocated, counted } of early.held) this.give(message, allocated, counted)
    // A demand held for the commit may go now (`dataWaits`).
    this.owner.touchTaskEnd()
  }

  /** Whether channel `ix`'s next data frame goes now, `ahead` bytes of data going before it: into its lane where that
   *  is empty, so that it takes its turn between the pieces of the other lanes' frames, else where the path has room. */
  takes(ix: number, ahead: number): boolean {
    return !this.mux.hasWaiting(ix) || this.path.room() - ahead - this.waitingBytes > 0
  }

  /** Whether channel `ix`'s next lossy value, of `bytes`, goes now: nothing of the channel waits, and the path takes it
   *  (`PathEstimate.takesLossy`). */
  takesLossy(ix: number, bytes: number): boolean {
    return !this.mux.hasWaiting(ix) && this.path.takesLossy(bytes, performance.now())
  }

  /** A value waits outside it for the path's room: a mark goes now unless one is in flight, as only a receipt frees
   *  room. */
  waitsForRoom(): void {
    const mark = this.path.takeDueMark(performance.now(), 'lossy')
    if (mark !== null) this.gather(mark, false)
  }

  /** Sends `frame` in the next message handed to the socket, or alone next to a full message. */
  carry(frame: Uint8Array<ArrayBuffer>): void {
    this.carried.push(frame)
  }

  /** Sends `frame`: the wire's own at once, data as its lane and the path's room allow. */
  send(frame: Uint8Array<ArrayBuffer>): void {
    if (this.closed) return
    const tag = readTag(frame)
    if (!isSequencedTag(tag)) return this.sendControl(frame)
    this.mux.push(frame)
    // A publish's head goes only with its body, which follows it at once.
    if (tag !== TAG.PUBLISH_TO) this.release()
  }

  /** A control frame goes now; one past a piece goes in pieces, all now. */
  private sendControl(frame: Uint8Array<ArrayBuffer>): void {
    // The server reads a PING at once: it keeps the probe alive while what waits for the commit
    // waits.
    if (this.early !== null && readTag(frame) === TAG.PING) return this.socket.send(frame)
    const { piece } = this.path.sizes(this.pingInterval)
    if (frame.byteLength <= piece) return this.gather(frame, false)
    const route = pieceRoute(frame, null)
    for (let at = 0; at < frame.byteLength; at += piece) {
      const slice = frame.subarray(at, Math.min(frame.byteLength, at + piece))
      this.hand(encode.piece(route.route, route.routeSeq, route.kind, frame.byteLength, slice))
    }
    if (this.mux.size === 0) this.path.rests(false)
  }

  /** Takes a RECEIPT that arrived at `at`, then sends what the room it freed allows. */
  receipt(receipt: Receipt, at: number): void {
    this.path.receipt(receipt, at)
    this.release()
    this.owner.onRoom()
  }

  /** Sends what waits, as far as the room goes, the lanes taking turns. */
  private release(): void {
    if (this.closed) return
    this.stopTimer()
    let blocked: 'path' | 'copies' | null = null
    let went = false
    const sizes = this.path.sizes(this.pingInterval)
    this.mux.turns((lane, units) => {
      let copyLimited = false
      const turn = this.serve(lane, sizes, () => void (copyLimited = true))
      went ||= turn === 'went'
      if (turn !== 'went' && blocked !== 'copies' && units.length > 0) {
        blocked = copyLimited ? 'copies' : 'path'
      }
      return turn
    })
    // A demand held behind the data that went may go now (`Demands`).
    if (went) this.owner.touchTaskEnd()
    const mark = this.path.takeDueMark(performance.now(), blocked === null ? null : 'data')
    if (mark !== null) this.gather(mark, false)
    // What waits for room keeps its busy run going, however empty the path gets meanwhile.
    this.path.rests(blocked !== null)
    // Data waits: the receipt the ask asks for frees room, or another wire frees copies.
    if (blocked !== 'copies') return
    this.timer = unrefTimer(setTimeout(this.lookAgain, WIRE_COPY_RETRY_MS))
  }

  private readonly lookAgain = (): void => {
    this.timer = null
    this.release()
    this.owner.onRoom()
  }

  private stopTimer(): void {
    if (this.timer !== null) clearTimeout(this.timer)
    this.timer = null
  }

  /** Lane `lane`'s turn: whole frames while they fit the room and a turn's bytes, or one piece of its head. */
  private serve(lane: number, { turn, whole }: Sizes, onCopyCap: () => void): Turn {
    let handed = 0
    for (;;) {
      // A unit goes in pieces once a piece of it went, or where it passes the largest whole frame, the room, or the turn
      // while another lane waits.
      const cutAbove =
        this.mux.underWay(lane) > 0 ? 0 : Math.min(whole, this.mux.size > 1 ? turn - handed : Number.POSITIVE_INFINITY)
      const room = (unit: Uint8Array<ArrayBuffer>) => this.roomFor(unit, cutAbove, handed, onCopyCap) - handed
      const handing = this.mux.take(lane, room, { turn: turn - handed, whole, pieces: handed === 0 })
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

  /** The room for `unit`, `handed` bytes into a turn: the path's, capped by the copy room where handing it leaves a copy
   *  with the socket, as a piece of a frame larger than `cutAbove` or the path's room does. */
  private roomFor(unit: Uint8Array<ArrayBuffer>, cutAbove: number, handed: number, onCopyCap: () => void): number {
    const room = this.path.room()
    const cut = unit.byteLength > Math.min(cutAbove, room - handed)
    if (!this.copies(cut && !isPublishBody(unit[0]))) return room
    const copyRoom = this.owner.copyRoom?.() ?? Number.POSITIVE_INFINITY
    if (copyRoom < room) {
      onCopyCap()
      return copyRoom
    }
    return room
  }

  /** Whether a message handed to the socket leaves a copy with it: one Telefunc `allocated` for it, a piece or frames
   *  joined, and on a socket that copies what it is handed, all. */
  private copies(allocated: boolean): boolean {
    return this.copiesOnSend || allocated
  }

  /** Hands `head` and its `body`, whole. */
  private handWhole(head: Uint8Array<ArrayBuffer>, body: Uint8Array<ArrayBuffer> | undefined): void {
    this.gather(head, true)
    if (body === undefined) return
    // Every subscriber's wire sends this same body: where the socket sends it uncopied,
    // it goes alone. Under a copy cap it goes alone too, so its copy is charged before
    // the next publish takes that room.
    if (isPublishBody(body[0]) && (!this.copiesOnSend || Number.isFinite(this.owner.copyRoom?.()))) {
      this.flush()
      this.counted(body)
      return this.give(body, false)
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
    if (body !== undefined && isPublishBody(body[0])) {
      this.hand(encode.piece(route.route, route.routeSeq, route.kind, unit.byteLength))
      this.path.handed(n)
      this.give(slice, false)
    } else this.hand(encode.piece(route.route, route.routeSeq, route.kind, unit.byteLength, slice))
    // Behind the piece's bytes, not in its descriptor's message, which ends where the body's own bytes are next.
    const mark = this.path.takeDueMark(performance.now(), null)
    if (mark !== null) this.gather(mark, false)
  }

  /** Adds `frame` to the message of this task's frames: data behind a frame that goes at once
   *  starts a new one, as does one that would take it past `WIRE_GATHER_BYTES` or that size
   *  alone. */
  private gather(frame: Uint8Array<ArrayBuffer>, data: boolean): void {
    const behind = data && this.gatheredAtOnce
    const alone = frame.byteLength >= WIRE_GATHER_BYTES
    if (behind || alone || this.gatheredBytes + frame.byteLength > WIRE_GATHER_BYTES) this.flush()
    this.takeCarried()
    this.gathered.push(frame)
    this.gatheredBytes += frame.byteLength
    if (!data) this.gatheredAtOnce = true
    this.counted(frame)
    this.gatheredInTask = true
    this.owner.touchTaskEnd()
  }

  /** As the task ends, what it gathered goes, with a mark where enough went unmarked: control frames as well as data,
   *  so that a large one, a RECONCILE, is confirmed as it arrives. */
  endTask(): void {
    if (!this.gatheredInTask) return
    this.gatheredInTask = false
    const mark = this.path.takeDueMark(performance.now(), null)
    if (mark !== null) this.gather(mark, false)
    this.flush()
    if (this.mux.size === 0) this.path.rests(false)
  }

  /** Hands the socket `message` alone, behind what was gathered, the carried frames riding ahead of it. */
  private hand(message: Uint8Array<ArrayBuffer>): void {
    this.flush()
    this.takeCarried()
    this.gathered.push(message)
    this.gatheredBytes += message.byteLength
    this.counted(message)
    this.flush()
  }

  /** Counts `frame` as handed to the path where its receiver counts it. */
  private counted(frame: Uint8Array<ArrayBuffer>): void {
    if (countsFrontier(frame)) this.path.handed(frame.byteLength)
  }

  /** Takes the carried frames, which go in the next message ahead of whatever is sent next. */
  private takeCarried(): void {
    if (this.carried.length === 0) return
    for (const frame of this.carried.splice(0)) {
      this.gathered.push(frame)
      this.gatheredBytes += frame.byteLength
      this.counted(frame)
    }
  }

  /** Hands the socket what it gathered, in one message: where that reached `WIRE_GATHER_BYTES`,
   *  without the carried frames and the rider, which follow in a message of their own. */
  flush(): void {
    if (this.closed) return
    const full = this.gatheredBytes >= WIRE_GATHER_BYTES
    if (!full) this.takeCarried()
    if (this.gathered.length === 0) return
    // Ahead of the frames: a PIECE descriptor ends its message, where the body's own bytes are
    // next.
    if (!full) {
      const rider = this.owner.rider()
      if (rider !== null) this.gathered.unshift(rider)
    }
    this.giveGathered()
    if (!full || this.closed) return
    this.takeCarried()
    const follow = this.owner.rider()
    if (follow !== null) this.gathered.unshift(follow)
    this.giveGathered()
  }

  /** Hands the socket the frames gathered, if any, in one message. */
  private giveGathered(): void {
    const frames = this.gathered
    const [first] = frames
    if (first === undefined) return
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
    const counted = frames.some(countsFrontier)
    const early = this.early === null ? 0 : earlyBytesOf(frames)
    frames.length = 0
    this.gatheredBytes = 0
    this.gatheredAtOnce = false
    this.give(message, message !== first || readTag(first) === TAG.PIECE, counted, early)
  }

  /** Hands the socket `message`: a copy it leaves (`copies`) counts against the owner's room
   *  till a receipt says the peer read past it, so only where the message holds a frame its
   *  receiver counts (`counted`). A frame dropped before it is handed was never counted. Till
   *  the commit, a probe's message of `early` bytes past what it may send waits, as does all
   *  behind it (`limitEarly`). */
  private give(message: Uint8Array<ArrayBuffer>, allocated: boolean, counted = true, early = 0): void {
    const ceiling = this.early
    if (ceiling !== null) {
      if (ceiling.held.length > 0 || early > ceiling.left) {
        ceiling.held.push({ message, allocated, counted })
        ceiling.bytes += message.byteLength
        return
      }
      ceiling.left -= early
    }
    this.socket.send(message)
    if (counted && this.copies(allocated)) this.owner.copied?.(message.byteLength, this.path.sent)
  }

  /** The socket closed: nothing more is handed to it, not even the frames already gathered or carried for it. */
  close(): void {
    this.closed = true
    this.early = null
    this.stopTimer()
    this.gathered.length = 0
    this.carried.length = 0
  }

  /** Whether channel `ix`'s frames wait for room, or may wait for the commit: till then the
   *  server reads none of a probe's data, and takes its demands at once. */
  dataWaits(ix: number): boolean {
    return this.early !== null || this.mux.hasWaiting(ix)
  }

  waitingPublishes(ix: number): number {
    return this.mux.publishesOf(ix)
  }

  dropWaitingPublishes(ix: number, seqs: readonly number[]): void {
    this.mux.dropPublishes(ix, seqs)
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

/** The bytes of `frames` the server counts against a probe's early bytes, frame by frame
 *  (`countsEarly`). */
function earlyBytesOf(frames: Uint8Array<ArrayBuffer>[]): number {
  let bytes = 0
  for (const frame of frames) if (countsEarly(frame)) bytes += frame.byteLength
  return bytes
}
