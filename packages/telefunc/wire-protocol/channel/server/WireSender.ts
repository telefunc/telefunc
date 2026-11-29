export { WireSender }
export type { WireSenderOwner }

import {
  LOSSY_CONFIRM_SLACK_MS,
  WIRE_PROBE_FIRST_BYTES,
  WIRE_PROBE_PAIR_BYTES,
  WIRE_QUEUE_DELAY_MS,
} from '../../constants.js'
import { encode } from '../../wire/frame.js'
import { HEADER, readTag } from '../../wire/header.js'
import { TAG, passesData } from '../../wire/tags.js'
import { assertProtocol } from '../../wire/protocolViolation.js'
import type { ServerChannel } from './ServerChannel.js'
import type { PeerSender } from './ServerReplay.js'
import type { ServerTransport, Wire } from './ChannelMux.js'
import type { ChannelHandle } from './SessionRegistry.js'
import type { Deliveries } from '../../flowControl/Deliveries.js'
import {
  countWaitingPublishes,
  droppingFrom,
  droppingLossy,
  droppingPublishes,
  type BufferedWireQueue,
} from '../../flowControl/server/waitingPublishes.js'
import { SocketWait, type SocketWaitOwner } from '../../flowControl/server/SocketWait.js'
import { ServerHeadroom } from '../../flowControl/server/ServerHeadroom.js'
import { ServerPieceReceiver } from '../../flowControl/server/ServerPieceReceiver.js'
import type { PieceReceiverOwner, PieceSocket } from '../../flowControl/pieces.js'
import { MemoryAccount } from './channelMemory.js'

/** The mux, which ends a wire. */
interface WireSenderOwner {
  /** Ends the wire for good, as a frame that breaks the protocol does. */
  terminateWire(wire: Wire): void
}
type WireSenderOptions = {
  owner: WireSenderOwner
  wire: Wire
  transport: ServerTransport<unknown>
  /** The wire's ping interval, which sizes the frames its headroom sends whole. */
  pingInterval: number
  /** The POST turn of the page's confirmations on SSE. */
  sseFlushThrottle: number
  /** What the wire delivered. */
  deliveries: Deliveries
  /** The channels of the session the wire carries, which its backlog counts; undefined before its RECONCILED. */
  heldChannels: () => ReadonlyMap<number, ChannelHandle> | undefined
  /** The channels attaching to the wire in this turn, which its backlog counts too. */
  attaching: ReadonlySet<ServerChannel>
  /** The ledger refused the wire what it holds for its page beyond its channels, in a frame the sender was handed: the
   *  owner ends the wire's session. */
  onPastBacklog: () => void
  /** The transport threw as it was handed a message of a wire that takes pieces: the owner ends the wire. */
  onSendError: (err: unknown) => void
}

/** A wire's headroom and the receiver that acknowledges what the wire took, on a wire that takes pieces. */
type WirePieces = { headroom: ServerHeadroom; receiver: ServerPieceReceiver }

/** Sends a wire's frames in call order, but for a RECONCILED and an attach probe's answer, which go ahead of what waits
 *  for the RECONCILED; has its owner end the wire once the ledger refuses it what it holds beyond its channels. The
 *  peers of its channels send through it, and once the wire closed it drops what they send. */
class WireSender implements PeerSender, SocketWaitOwner, PieceReceiverOwner {
  private readonly owner: WireSenderOwner
  private readonly wire: Wire
  private readonly transport: ServerTransport<unknown>
  private readonly mode:
    | { kind: 'pieced'; pieces: WirePieces; queue: ServerHeadroom }
    | { kind: 'buffered'; queue: BufferedWireQueue }
  private readonly sseFlushThrottle: number
  /** How long the frames that go at once wait behind what the socket holds. */
  private readonly wait = new SocketWait({ owner: this })
  private readonly deliveries: Deliveries
  private readonly heldChannels: () => ReadonlyMap<number, ChannelHandle> | undefined
  private readonly attaching: ReadonlySet<ServerChannel>
  private readonly onPastBacklog: () => void
  /** `'pastBacklog'`: the ledger refused the wire its backlog, and its owner ends the wire: it hands nothing more.
   *  `'closed'`: the wire closed: it takes no new sends and holds nothing but the channels' ends kept in `lastEnds`,
   *  which go to the socket ahead of its close. */
  private state: 'open' | 'pastBacklog' | 'closed' = 'open'
  /** What may be written before the backlog is measured again (`measureBacklogRoom`). */
  private backlogRoom = 0
  /** What the wire holds for its page that none of its channels holds, held in the ledger as of its last measure. */
  private readonly memory = new MemoryAccount()
  /** The largest frame sent on the wire. */
  private largestSent = 0
  /** A RECONCILED is owed: what is sent meanwhile is held behind it. */
  private owed = false
  /** What was sent while a RECONCILED was owed, in order: channels' frames, which their replay also keeps, and the
   *  wire's own control frames, which the next attach sends anew if the wire goes. */
  private readonly held: Uint8Array<ArrayBuffer>[] = []
  /** Their bytes, which the backlog counts as it does what the socket holds. */
  private heldBytes = 0
  /** WebSocket attach probe answers waiting to ride the RECONCILED. */
  private readonly probeAnswers: Uint8Array<ArrayBuffer>[] = []
  /** The channels' ends a close the server decides keeps for the transport, in their order (see `close`). */
  private readonly lastEnds: Uint8Array<ArrayBuffer>[] = []

  constructor({
    owner,
    wire,
    transport,
    pingInterval,
    sseFlushThrottle,
    deliveries,
    heldChannels,
    attaching,
    onPastBacklog,
    onSendError,
  }: WireSenderOptions) {
    this.owner = owner
    this.wire = wire
    this.transport = transport
    if (transport.wholeMessages) {
      const socket = new TransportSocket({ transport, wire, onSendError })
      const headroom = new ServerHeadroom({ socket, pingInterval })
      this.mode = {
        kind: 'pieced',
        pieces: { headroom, receiver: new ServerPieceReceiver({ owner: this }) },
        queue: headroom,
      }
    } else {
      this.mode = { kind: 'buffered', queue: transport.queueOf(wire) }
    }
    this.sseFlushThrottle = sseFlushThrottle
    this.deliveries = deliveries
    this.heldChannels = heldChannels
    this.attaching = attaching
    this.onPastBacklog = onPastBacklog
    if (this.mode.kind === 'buffered') this.mode.queue.whenTaken?.(this.rebalanceMemory)
  }

  get pieces(): WirePieces | null {
    return this.mode.kind === 'pieced' ? this.mode.pieces : null
  }

  /** A WebSocket page's confirmation waits behind its wire's queues; an SSE page's waits for its POST's turn: the
   *  throttle, or the POST ahead of it, which takes a round trip. */
  behindAfter(roundTrip: number): number {
    const wait = this.pieces ? WIRE_QUEUE_DELAY_MS : Math.max(this.sseFlushThrottle, roundTrip)
    return LOSSY_CONFIRM_SLACK_MS + wait + roundTrip
  }

  send(frame: Uint8Array<ArrayBuffer>): void {
    if (!this.admit(frame)) return
    if (!this.owed) return this.hand(frame)
    this.held.push(frame)
    this.heldBytes += frame.byteLength
  }

  sendPublish(index: number, seq: number, body: Uint8Array<ArrayBuffer>): void {
    if (this.state !== 'open') return
    const bytes = HEADER + body.byteLength
    if (!this.owed && bytes <= this.backlogRoom) {
      const { mode } = this
      if (mode.kind === 'pieced') {
        const room = mode.queue.gatherRoom(bytes)
        if (room !== undefined) {
          this.handGatheredPublish(body.byteLength, bytes)
          mode.queue.sender.gatherPublish(index, seq, body, room)
          return
        }
      } else if (mode.queue.canGatherPublish(bytes)) {
        this.handGatheredPublish(body.byteLength, bytes)
        mode.queue.gatherPublish(index, seq, body)
        return
      }
    }
    this.send(encode.publishTo(index, seq))
    this.send(body)
  }

  private handGatheredPublish(bodyBytes: number, bytes: number): void {
    this.backlogRoom -= bytes
    this.largestSent = Math.max(this.largestSent, HEADER, bodyBytes)
    this.wait.handed(bytes, false, performance.now())
  }

  /** A RECONCILE is answered: what is sent from now, its replay first, goes behind its RECONCILED (`sendReconciled`),
   *  so the page reads that first on every host and transport. A page has one RECONCILE out at a time. */
  owesReconciled(): void {
    assertProtocol(!this.owed, 'RECONCILE while its wire owes a RECONCILED')
    this.owed = true
    // What is held is measured from its first frame, on every host.
    this.backlogRoom = 0
  }

  /** An attach probe's answer precedes the RECONCILED, which may take time to arrive in full. */
  answerProbe(ix: number, probe: number): void {
    const answer = encode.bdpPingAck(ix, probe, Infinity, Infinity)
    if (!this.admit(answer)) return
    if (!this.pieces) return this.hand(answer)
    this.probeAnswers.push(answer)
    this.heldBytes += answer.byteLength
  }

  /** The RECONCILED goes ahead of what was held, and that follows, in order. */
  sendReconciled(reconciled: Uint8Array<ArrayBuffer>): void {
    this.owed = false
    if (this.admit(reconciled)) {
      const first = this.probeAnswers[0]
      if (first !== undefined) {
        const bytes = first.byteLength * this.probeAnswers.length
        // Keep a large group of replies out of the first message of an unmeasured link.
        const carry = bytes <= WIRE_PROBE_FIRST_BYTES && bytes + reconciled.byteLength <= 2 * WIRE_PROBE_PAIR_BYTES
        for (const answer of this.probeAnswers) {
          if (carry) this.carry(answer)
          else this.hand(answer)
        }
      }
      this.hand(reconciled)
      // A receipt can leave while a large reply waits behind data in pieces.
      const sender = this.pieces?.headroom.sender
      if (sender?.dataWaits) sender.flush()
    }
    this.probeAnswers.length = 0
    // `hand` gives the frame to the transport only, which sends nothing back through here meanwhile.
    for (const frame of this.held) this.hand(frame)
    this.held.length = 0
    this.heldBytes = 0
  }

  get isOpen(): boolean {
    return this.state === 'open'
  }

  waitingPublishes(ix: number): number {
    const queued = this.mode.queue.waitingPublishes(ix)
    return this.held.length === 0 ? queued : queued + countWaitingPublishes(this.held, ix)
  }

  dropWaitingPublishes(ix: number, seqs: readonly number[]): void {
    if (this.held.length === 0) return this.mode.queue.dropWaitingPublishes(ix, seqs)
    const queued = this.mode.queue.waitingPublishes(ix)
    this.mode.queue.dropWaitingPublishes(ix, seqs)
    // What is held for a RECONCILED is newer than what the transport holds: the seqs the transport had no head of.
    this.dropHeld(droppingPublishes(ix, seqs.slice(queued - this.mode.queue.waitingPublishes(ix))))
  }

  dropWaitingFrom(ix: number, from: 'publish' | 'start'): void {
    if (this.held.length === 0) return this.mode.queue.dropWaitingFrom(ix, from)
    // From a publish the transport holds on, all of the channel's frames held behind it go too.
    const fromStart = from === 'start' || this.mode.queue.waitingPublishes(ix) > 0
    this.mode.queue.dropWaitingFrom(ix, from)
    this.dropHeld(droppingFrom(ix, fromStart ? 'start' : 'publish'))
  }

  /** The socket has no byte of what the transport holds, nor of what the wire holds for a RECONCILED, which is newer. */
  dropUngiven(ix: number): number {
    const dropped = this.mode.queue.dropUngiven(ix)
    if (this.held.length === 0) return dropped
    const cut = droppingLossy(ix)
    this.dropHeld(cut.drops)
    return dropped + cut.count()
  }

  /** `drops` is asked in the order the frames were held. */
  private dropHeld(drops: (frame: Uint8Array) => boolean): void {
    let kept = 0
    for (const frame of this.held) {
      if (!drops(frame)) this.held[kept++] = frame
      else this.heldBytes -= frame.byteLength
    }
    this.held.length = kept
  }

  /** Counts `frame` against what the wire may hold, whether it is handed now or held for a RECONCILED; false once the
   *  ledger refused the wire its backlog, and the owner is told, after the turn, to end the wire's session. */
  private admit(frame: Uint8Array<ArrayBuffer>): boolean {
    if (this.state !== 'open') return false
    if (frame.byteLength > this.largestSent) this.largestSent = frame.byteLength
    if (frame.byteLength > this.backlogRoom) {
      this.backlogRoom = this.measureBacklogRoom()
      if (this.backlogRoom < 0) {
        this.state = 'pastBacklog'
        queueMicrotask(this.onPastBacklog)
        return false
      }
    }
    this.backlogRoom -= frame.byteLength
    return true
  }

  /** Gives an admitted frame to the transport. */
  private hand(frame: Uint8Array<ArrayBuffer>): void {
    if (this.state !== 'open') return
    if (frame[0] === TAG.ACK_RES) this.pieces?.receiver.answering()
    const at = performance.now()
    this.wait.handed(frame.byteLength, passesData(readTag(frame)), at)
    if (this.pieces) this.pieces.headroom.send(frame)
    else this.transport.sendNow(this.wire, frame)
  }

  carry(frame: Uint8Array<ArrayBuffer>): void {
    if (this.pieces) this.pieces.headroom.sender.carry(() => frame)
    else this.send(frame)
  }

  /** `PieceReceiverOwner`: its receiver's acknowledgement goes as any frame of the wire does. */
  sendAck(frame: Uint8Array<ArrayBuffer>): void {
    this.send(frame)
  }

  carryAck(take: () => Uint8Array<ArrayBuffer> | null): void {
    this.pieces?.headroom.sender.carry(take)
  }

  sendWait(): SocketWait {
    return this.wait
  }

  deliveredBefore(ms: number): number {
    return this.state === 'closed' ? 0 : this.deliveries.beforeHandled(ms)
  }

  terminate(): void {
    this.owner.terminateWire(this.wire)
  }

  /** The wire closed: drops what is sent from now on, and stops its headroom. `ends: 'first'`, at an end the server
   *  decides: the channels' ends decided before it (`ERROR`) that the socket has no byte of are kept, in their order,
   *  for `handLastEnds` to give the transport once the close is decided; what it holds for a RECONCILED goes after what
   *  its piece sender holds. `'dropped'` drops them too. */
  close(ends: 'first' | 'dropped' = 'dropped'): void {
    if (ends === 'first') this.lastEnds.push(...this.ungivenEnds())
    else this.lastEnds.length = 0
    this.state = 'closed'
    this.owed = false
    this.probeAnswers.length = 0
    this.held.length = 0
    this.heldBytes = 0
    this.pieces?.headroom.close()
    this.releaseMemory()
  }

  /** What the wire held for its page goes from the ledger once nothing holds it: at once, but for the events its stream
   *  still holds, which stay in it till the stream lets go of them (`whenLetGo`). */
  private releaseMemory(): void {
    const { mode } = this
    if (mode.kind === 'pieced') return this.memory.release()
    const more = mode.queue.copiedBytes - this.memory.heldBytes
    if (more > 0) this.memory.hold(more)
    else this.memory.letGo(-more)
    mode.queue.whenLetGo(() => this.memory.release())
  }

  /** Gives the transport the channels' ends `close('first')` kept, as they would have gone on the wire. */
  handLastEnds(): void {
    for (const frame of this.lastEnds.splice(0)) this.transport.sendNow(this.wire, frame)
  }

  /** The channels' ends the socket has no byte of, taken from what holds them, in the order they go. */
  private ungivenEnds(): Uint8Array<ArrayBuffer>[] {
    const ends: Uint8Array<ArrayBuffer>[] = []
    const take = (frame: Uint8Array<ArrayBuffer>) => {
      if (frame[0] !== TAG.ERROR) return false
      ends.push(frame)
      return true
    }
    this.pieces?.headroom.sender.dropUngiven(take)
    for (const frame of this.held) take(frame)
    return ends
  }

  /** What its socket holds unsent, and what its piece sender hasn't handed it. */
  bufferedAmount(): number | undefined {
    if (this.state === 'closed') return 0
    const socket = this.transport.bufferedAmount(this.wire)
    return socket === undefined ? undefined : socket + (this.pieces?.headroom.sender.unhandedBytes ?? 0)
  }

  /** What a frame that goes at once counts as ahead of it: the transport's `queuedAhead` where it has one. */
  queuedAhead(): number | undefined {
    if (this.state === 'closed') return 0
    return this.transport.queuedAhead ? this.transport.queuedAhead(this.wire) : this.bufferedAmount()
  }

  /** Its page took what it was sent: what the ledger holds for the wire and it no longer holds goes. A wire the ledger
   *  holds nothing for has nothing to let go of. */
  readonly rebalanceMemory = (): void => {
    if (this.state === 'closed' || this.memory.heldBytes === 0) return
    this.backlogRoom = Math.max(0, this.measureBacklogRoom())
  }

  /** What the wire may hold, less what it holds, in its socket, for a RECONCILED and as its events' copies: below 0 once
   *  the ledger refuses the wire the part of that no channel holds. What it may hold is what its channels hold, room for one
   *  largest frame, and what the ledger holds for the wire: what passes the first two is what nothing else bounds, the
   *  answers to what its page sends and the copies of what its page doesn't take, which this takes to the ledger. Each
   *  event counts as its frame and as its copy. `Infinity` if the runtime can't tell the socket's while no RECONCILED is
   *  owed: what is held counts on every host, the socket's as nothing where unknown. */
  private measureBacklogRoom(): number {
    const socket = this.bufferedAmount()
    let allowed = this.largestSent
    for (const channel of this.channels()) allowed += channel._memory.heldBytes
    // What the wire's events take as copies of their frames: SSE's base64.
    const copied = this.mode.kind === 'buffered' ? this.mode.queue.copiedBytes : 0
    const holds = (socket ?? 0) + this.heldBytes + copied
    this.holdForWire(holds - allowed)
    return socket === undefined && !this.owed ? Infinity : this.memory.heldBytes + allowed - holds
  }

  /** Has the ledger hold `bytes` for the wire, none where they are below 0, and as much again where that lets go of
   *  nothing, so the wire measures again only once it holds about that much more. What the ledger refuses stays unheld. */
  private holdForWire(bytes: number): void {
    const need = Math.max(0, bytes)
    const held = this.memory.heldBytes
    if (need <= held) {
      if (held > 2 * need) this.memory.letGo(held - 2 * need)
      return
    }
    if (this.memory.tryHold(need - held) && this.memory.fits(need)) this.memory.hold(need)
  }

  /** The channels the wire's send backlog counts: its session's, and those attaching in this turn. */
  private channels(): Set<ServerChannel> {
    const channels = new Set(this.attaching)
    for (const { channel } of this.heldChannels()?.values() ?? []) channels.add(channel)
    return channels
  }
}

/** A server wire's socket, as its piece sender hands it messages. */
class TransportSocket implements PieceSocket {
  private readonly transport: ServerTransport<unknown>
  private readonly wire: Wire
  private readonly onSendError: (err: unknown) => void
  /** A send threw: the socket takes nothing more. */
  private failed = false

  constructor({ transport, wire, onSendError }: Pick<WireSenderOptions, 'transport' | 'wire' | 'onSendError'>) {
    this.transport = transport
    this.wire = wire
    this.onSendError = onSendError
  }

  /** Tells a failed send after the turn: a close within it would leave the copies its sender goes on counting. */
  send(message: Uint8Array<ArrayBuffer>): void {
    if (this.failed) return
    try {
      this.transport.sendNow(this.wire, message)
    } catch (err) {
      this.failed = true
      queueMicrotask(() => this.onSendError(err))
    }
  }

  get bufferedAmount(): number {
    return this.transport.bufferedAmount(this.wire) ?? 0
  }

  get copiesOnSend(): boolean {
    return this.transport.copiesOnSend === true
  }
}
