export { WireSender }

import { WIRE_SEND_AHEAD_MIN_BYTES } from '../../constants.js'
import { encode, type Receipt } from '../../wire/frame.js'
import { TAG } from '../../wire/tags.js'
import { assertProtocol } from '../../wire/protocolViolation.js'
import { heartbeatHold } from '../../wire/pingDeadline.js'
import { assert } from '../../../utils/assert.js'
import { SocketSender, type SocketSenderOwner } from '../../wire/SocketSender.js'
import type { ServerChannel } from './ServerChannel.js'
import type { PeerSender } from './IndexedPeer.js'
import type { ServerTransport, Wire } from './ChannelMux.js'
import type { ChannelHandle } from './SessionRegistry.js'
import { WireMux, lossyOf, type BufferedWireQueue } from '../../flowControl/WireMux.js'
import { Demands } from '../../flowControl/Demands.js'
import { TaskEnd } from '../../flowControl/TaskEnd.js'
import { Ingress, type IngressOwner } from '../../flowControl/Ingress.js'
import type { PathEstimate } from '../../flowControl/PathEstimate.js'
import { eventBytes, recordBytes } from '../../wire/carrierBytes.js'
import { MemoryAccount, channelMemory } from './channelMemory.js'
import { RoomWakes } from '../LossyStream.js'
import { Fifo } from '../../../utils/Fifo.js'
import { DeadlineTimer } from '../DeadlineTimer.js'

type WireSenderOptions = {
  /** Ends the wire for good, as a frame that breaks the protocol does. */
  terminate: () => void
  wire: Wire
  transport: ServerTransport<unknown>
  /** The wire's ping interval, which sizes the frames it sends whole. */
  pingInterval: number
  /** The channels of the session the wire carries, which its backlog counts; undefined before its RECONCILED. */
  heldChannels: () => ReadonlyMap<number, ChannelHandle> | undefined
  /** The channels attaching to the wire in this turn, which its backlog counts too. */
  attaching: ReadonlySet<ServerChannel>
  /** The ledger refused the wire what it holds for its page beyond its channels, in a frame the sender was handed: the
   *  owner drops the wire. */
  onPastBacklog: () => void
  /** The transport threw as it was handed a message of a WebSocket wire: the owner drops the wire. */
  onSendFailed: (err: unknown) => void
}

/** Sends a wire's frames in call order, but for a RECONCILED, which goes ahead of what waits for it; has its owner end
 *  the wire once the ledger refuses it what it holds beyond its channels. The peers of its channels send through it,
 *  and once the wire closed it drops what they send. Its `ingress` reads what the page sends on the wire, and its
 *  RECEIPTs go through it. */
class WireSender implements PeerSender, SocketSenderOwner, IngressOwner {
  readonly terminate: () => void
  private readonly wire: Wire
  private readonly transport: ServerTransport<unknown>
  private readonly pingInterval: number
  private readonly mode: { kind: 'socket'; sender: SocketSender } | { kind: 'buffered'; queue: BufferedWireQueue }
  readonly ingress = new Ingress(this)
  /** The copies a WebSocket holds that the page hasn't read: where each ends, of what counts, and its bytes. */
  private readonly copies = new Fifo<{ end: number; bytes: number }>()
  /** What waits for the path to take more: lossy values (`LossyStream`). */
  private readonly roomWakes = new RoomWakes()
  private readonly demands: Demands
  /** What the wire's parts owe goes as the task ends: the credit demands, the receipt owed,
   *  then the message. */
  readonly touchTaskEnd = new TaskEnd({
    demands: () => this.demands.endTask(),
    receipt: () => this.ingress.endTask(),
    carrier: () => this.queue.endTask(),
  }).touch
  private readonly heldChannels: () => ReadonlyMap<number, ChannelHandle> | undefined
  private readonly attaching: ReadonlySet<ServerChannel>
  private readonly onPastBacklog: () => void
  private readonly onSendFailed: (err: unknown) => void
  /** `'pastBacklog'`: the ledger refused the wire its backlog, and its owner ends the
   *  wire: it hands nothing more. `'sendFailed'`: the same, where the transport threw on
   *  a message. `'sealed'`: its last frame went behind what it held (`seal`): it hands
   *  nothing more. `'closed'`: the wire closed: it takes no new sends and holds nothing
   *  but the channels' ends kept in `lastEnds`, which go to the socket ahead of its
   *  close. */
  private state: 'open' | 'pastBacklog' | 'sendFailed' | 'sealed' | 'closed' = 'open'
  /** What may be written before the backlog is measured again (`measureBacklogRoom`). */
  private backlogRoom = 0
  /** What the wire holds for its page that none of its channels holds, held in the ledger as of its last measure. */
  private readonly memory = new MemoryAccount()
  /** The largest frame sent on the wire. */
  private largestSent = 0
  /** When the last receipt `uploadArrived` sent went. */
  private progressAt = Number.NEGATIVE_INFINITY
  /** When bytes of the page's streaming upload last arrived. */
  private uploadAt = Number.NEGATIVE_INFINITY
  /** Waits for the receipt `uploadArrived` owes to fall due, whether or not more bytes arrive
   *  by then. */
  private readonly progressTimer = new DeadlineTimer({ unref: true })
  /** A RECONCILED is owed: what is sent meanwhile is held behind it. */
  private owed = false
  /** What was sent while a RECONCILED was owed, each channel's in order: channels' frames, which their replay also
   *  keeps, and the wire's own control frames, which the next attach sends anew if the wire goes. */
  private readonly held = new WireMux({ frameOf: (frame: Uint8Array<ArrayBuffer>) => frame })
  /** The channels' ends a close the server decides keeps for the transport, in their order (see `close`). */
  private readonly lastEnds: Uint8Array<ArrayBuffer>[] = []

  constructor({
    terminate,
    wire,
    transport,
    pingInterval,
    heldChannels,
    attaching,
    onPastBacklog,
    onSendFailed,
  }: WireSenderOptions) {
    this.terminate = terminate
    this.wire = wire
    this.transport = transport
    this.pingInterval = pingInterval
    if (transport.wholeMessages) {
      const socket = {
        send: (message: Uint8Array<ArrayBuffer>) => this.sendNow(message),
        copiesOnSend: transport.copiesOnSend === true,
      }
      const sender = new SocketSender({ socket, owner: this, pingInterval })
      this.mode = { kind: 'socket', sender }
    } else {
      const queue = transport.queueOf(wire)
      this.mode = { kind: 'buffered', queue }
      queue.bind({
        onTaken: () => {
          this.rebalanceMemory()
          this.onRoom()
        },
        rider: this.rider,
        touchTaskEnd: this.touchTaskEnd,
      })
    }
    this.demands = new Demands({
      path: this.path,
      send: (frame) => this.send(frame),
      touchTaskEnd: this.touchTaskEnd,
      dataWaits: (ix) => this.queue.dataWaits(ix),
    })
    this.heldChannels = heldChannels
    this.attaching = attaching
    this.onPastBacklog = onPastBacklog
    this.onSendFailed = onSendFailed
  }

  /** Whether the page's messages arrive whole, as on a WebSocket, where several frames share one. */
  get wholeMessages(): boolean {
    return this.mode.kind === 'socket'
  }

  private get queue(): SocketSender | BufferedWireQueue {
    const { mode } = this
    return mode.kind === 'socket' ? mode.sender : mode.queue
  }

  /** What this side knows of its path to the page. */
  get path(): PathEstimate {
    return this.queue.path
  }

  /** The bytes a page's record of `bytes` counts on this wire: a WebSocket's frame, or an upload's record. */
  units(bytes: number): number {
    return this.mode.kind === 'socket' ? bytes : recordBytes(bytes)
  }

  /** Takes the page's RECEIPT, which arrived at `at`: what it read frees room, and copies. */
  receipt(receipt: Receipt, at: number): void {
    // Its wire's turns stop as it closes (`runInboundTurn`).
    assert(this.state !== 'closed')
    const { mode } = this
    if (mode.kind === 'socket') mode.sender.receipt(receipt, at)
    else {
      mode.queue.receipt(receipt, at)
      this.onRoom()
    }
    this.releaseCopies()
    this.rebalanceMemory()
  }

  /** `SocketSenderOwner`: the path took more. */
  onRoom(): void {
    if (this.state !== 'open' || this.owed) return
    this.roomWakes.wakeAll()
  }

  wakeOnRoom(wake: () => void): void {
    if (this.state === 'closed' || this.roomWakes.add(wake, this.path.lossyWaitMs(performance.now()))) return
    if (this.owed) return
    this.queue.waitsForRoom()
  }

  /** Channel `ix`'s credit ran out on the axes `starved` reads. */
  demand(ix: number, starved: () => number): void {
    this.demands.add(ix, starved)
  }

  /** Expected wait in ms for a riding frame, including the batch heartbeat hold and the round
   *  trip, which is an interval until measured. */
  rideMs(): number {
    let rtt = this.pingInterval
    if (Number.isFinite(this.path.baseRtt)) rtt = this.path.baseRtt
    const hold = heartbeatHold(this.pingInterval, this.transport.type)
    return this.pingInterval + hold + rtt
  }

  /** Bytes of the page's streaming upload arrived. Its PING waits behind the frame they belong
   *  to, so once its event stream took nothing for longer than the page waits to send it, the
   *  receipt goes, whether or not more bytes arrive by then, which tells the page the wire is
   *  alive: at most one each such wait, however long it is held. */
  uploadArrived(): void {
    assert(this.mode.kind === 'buffered')
    this.uploadAt = performance.now()
    if (!this.progressTimer.armed) this.sendProgress()
  }

  /** Sends the receipt for the upload bytes that arrived since the event stream last sent, once
   *  it is due. */
  private readonly sendProgress = (): void => {
    const { mode } = this
    assert(mode.kind === 'buffered')
    // A wire that ended, or whose session moved to another wire, tells the page nothing.
    if (this.state !== 'open' || this.heldChannels() === undefined) return
    const answeredAt = Math.max(mode.queue.lastSentAt, this.progressAt)
    // What the event stream sent since the bytes arrived told the page the wire is alive.
    if (this.uploadAt <= answeredAt) return
    // A quarter interval past the page's PING, whose PONG goes first where nothing holds it back.
    const dueAt = answeredAt + 1.25 * this.pingInterval
    const now = performance.now()
    if (now < dueAt) return this.progressTimer.arm(dueAt, this.sendProgress)
    this.progressAt = now
    this.send(this.ingress.take())
  }

  /** `IngressOwner`: a RECEIPT owed past riding goes as any frame of the wire does. */
  sendReceipt(frame: Uint8Array<ArrayBuffer>): void {
    this.send(frame)
  }

  /** `SocketSenderOwner`: the RECEIPT that rides each message the wire forms. */
  readonly rider = (): Uint8Array<ArrayBuffer> | null => this.ingress.takeRider()

  /** `SocketSenderOwner`: copies the ledger has no room for wait once a send-ahead's worth is unread. */
  copyRoom(): number {
    if (channelMemory.hasCopyRoom()) return Number.POSITIVE_INFINITY
    const { path } = this
    let unread = 0
    for (const copy of this.copies) if (copy.end > path.took) unread += copy.bytes
    return WIRE_SEND_AHEAD_MIN_BYTES - unread
  }

  copied(bytes: number, end: number): void {
    this.copies.push({ end, bytes })
    channelMemory.addWireCopies(bytes)
  }

  /** The page read what the copies up to its receipt held. */
  private releaseCopies(upTo = this.path.took): void {
    let released = 0
    for (let copy = this.copies.peek(); copy !== undefined && copy.end <= upTo; copy = this.copies.peek()) {
      released += copy.bytes
      this.copies.shift()
    }
    if (released > 0) channelMemory.dropWireCopies(released)
  }

  send(frame: Uint8Array<ArrayBuffer>): void {
    if (!this.admit(frame)) return
    if (!this.owed) return this.hand(frame)
    this.held.push(frame)
  }

  sendPublish(index: number, seq: number, body: Uint8Array<ArrayBuffer>): void {
    if (this.state !== 'open') return
    this.send(encode.publishTo(index, seq))
    this.send(body)
  }

  /** A RECONCILE is answered: the page reads its RECONCILED before what is sent from now, its replay first. */
  owesReconciled(): void {
    assertProtocol(!this.owed, 'RECONCILE while its wire owes a RECONCILED')
    this.owed = true
    // What is held is measured from its first frame, on every host.
    this.backlogRoom = 0
  }

  /** The wire's last frame, `last`, goes behind all its stream holds, which goes without the path's room: nothing goes
   *  after it. Only an HTTP wire ends so, as a page moves off SSE alone. */
  seal(last: Uint8Array<ArrayBuffer>): void {
    const { mode } = this
    assert(mode.kind === 'buffered')
    assert(!this.owed)
    // Not measured: the session moved off the wire, so its channels' frames it holds would count as the wire's own.
    if (this.state !== 'open') return
    this.state = 'sealed'
    this.progressTimer.disarm()
    mode.queue.seal(last)
  }

  /** The RECONCILED goes ahead of what was held, and that follows, in order; then
   *  the lossy values that waited for it. */
  sendReconciled(reconciled: Uint8Array<ArrayBuffer>): void {
    if (this.admit(reconciled)) this.hand(reconciled)
    for (const frame of this.held.clear()) this.hand(frame)
    this.owed = false
    this.onRoom()
  }

  get isOpen(): boolean {
    return this.state === 'open'
  }

  waitingPublishes(ix: number): number {
    return this.queue.waitingPublishes(ix) + this.held.publishesOf(ix)
  }

  dropWaitingPublishes(ix: number, seqs: readonly number[]): void {
    this.queue.dropWaitingPublishes(ix, seqs)
    this.held.dropPublishes(ix, seqs)
  }

  dropWaitingFrom(ix: number, from: 'publish' | 'start'): void {
    // From a publish the transport holds on, all of the channel's frames held behind it go too.
    const fromStart = from === 'start' || this.queue.waitingPublishes(ix) > 0
    this.queue.dropWaitingFrom(ix, from)
    this.held.dropFrom(ix, fromStart ? 'start' : 'publish')
  }

  /** The socket has no byte of what the transport holds, nor of what the wire holds for a RECONCILED, which is newer. */
  dropUngiven(ix: number): number {
    const lossy = lossyOf(ix)
    this.held.remove(lossy.drops)
    return this.queue.dropUngiven(ix) + lossy.count()
  }

  /** Hands the transport a message of the socket's. The owner is told of one it throws on
   *  after the turn, as a close within it would leave the copies the socket's sender goes
   *  on counting. */
  private sendNow(message: Uint8Array<ArrayBuffer>): void {
    if (this.state === 'sendFailed') return
    try {
      this.transport.sendNow(this.wire, message)
    } catch (err) {
      this.state = 'sendFailed'
      queueMicrotask(() => this.onSendFailed(err))
    }
  }

  /** Counts `frame` against what the wire may hold, whether it is handed now or held for a RECONCILED; false once the
   *  ledger refused the wire its backlog, and the owner is told, after the turn, to drop the wire. */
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
    const { mode } = this
    if (mode.kind === 'socket') mode.sender.send(frame)
    else this.transport.sendNow(this.wire, frame)
  }

  carry(frame: Uint8Array<ArrayBuffer>): void {
    const { mode } = this
    assert(mode.kind === 'socket')
    if (this.admit(frame)) mode.sender.carry(frame)
  }

  /** Whether channel `ix`'s next lossy value, of `bytes`, goes on the wire now: nothing of the channel waits ahead of
   *  it, and the path takes it (`PathEstimate.takesLossy`). */
  lossyTakes(ix: number, bytes: number): boolean {
    if (this.state !== 'open' || this.owed || this.queue.waitingPublishes(ix) > 0) return false
    return this.path.takesLossy(this.pathBytes(bytes), performance.now())
  }

  /** Whether lossy values of `bytes`, the oldest waiting since `oldestAt`, fall behind the path
   *  (`PathEstimate.fallsBehind`). */
  lossyFallsBehind(bytes: number, oldestAt: number, now: number): boolean {
    return this.path.fallsBehind(this.pathBytes(bytes), oldestAt, now)
  }

  /** The bytes its path counts for frames of `bytes`: a WebSocket's, or their SSE events'. */
  private pathBytes(bytes: number): number {
    return this.mode.kind === 'socket' ? bytes : eventBytes(bytes)
  }

  /** The wire closed: drops what is sent from now on and the wakes it holds, and stops its sender. `ends: 'first'`, at an end the server
   *  decides: the channels' ends decided before it (`ERROR`) that the socket has no byte of are kept, in their order,
   *  for `handLastEnds` to give the transport once the close is decided; what it holds for a RECONCILED goes after what
   *  its socket sender holds. `'dropped'` drops them too. */
  close(ends: 'first' | 'dropped' = 'dropped'): void {
    if (ends === 'first') this.lastEnds.push(...this.ungivenEnds())
    else this.lastEnds.length = 0
    this.state = 'closed'
    this.owed = false
    this.held.clear()
    this.roomWakes.clear()
    this.progressTimer.disarm()
    if (this.mode.kind === 'socket') this.mode.sender.close()
    this.releaseCopies(Number.POSITIVE_INFINITY)
    this.releaseMemory()
  }

  /** What the wire held for its page goes from the ledger once nothing holds it: at once, but for the events its stream
   *  still holds, which stay in it till the stream lets go of them (`whenLetGo`). */
  private releaseMemory(): void {
    const { mode } = this
    if (mode.kind === 'socket') return this.memory.release()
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
    if (this.mode.kind === 'socket') this.mode.sender.dropUngivenWhere(take)
    for (const frame of this.held) take(frame)
    return ends
  }

  /** What its socket holds unsent, and what its sender hasn't handed it. */
  bufferedAmount(): number | undefined {
    if (this.state === 'closed') return 0
    const socket = this.transport.bufferedAmount(this.wire)
    const unhanded = this.mode.kind === 'socket' ? this.mode.sender.unhandedBytes : 0
    return socket === undefined ? undefined : socket + unhanded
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
    for (const channel of this.attaching) allowed += channel._memory.heldBytes
    for (const { channel } of this.heldChannels()?.values() ?? [])
      if (!this.attaching.has(channel)) allowed += channel._memory.heldBytes
    // What the wire's events take as copies of their frames: SSE's base64.
    const copied = this.mode.kind === 'buffered' ? this.mode.queue.copiedBytes : 0
    const holds = (socket ?? 0) + this.held.bytes + copied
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
}
