export { WsTransport }

import { assert } from '../../../utils/assert.js'
import { createDeferred, type Deferred } from '../../../utils/createDeferred.js'
import {
  CHANNEL_PING_INTERVAL_MIN_MS,
  CHANNEL_TRANSPORT,
  WS_CLOSE_PAGE_LEFT,
  WS_CLOSE_REFUSED,
  WS_CLOSE_WIRE_VERSION,
} from '../../constants.js'
import { countsFrontier } from '../../flowControl/PathEstimate.js'
import { PIECE_KIND, decode, encode, isOneFrame, messageFrames, type DecodedFrame } from '../../wire/frame.js'
import { Fragments } from '../../wire/fragments.js'
import { ProtocolViolationError, assertProtocol } from '../../wire/protocolViolation.js'
import { SocketSender } from '../../wire/SocketSender.js'
import { TAG, isPublishBody } from '../../wire/tags.js'
import { pairPublishes, type ReceivedFrame } from './pairPublishes.js'
import { WireLink } from './WireLink.js'
import type { ReadyPayload, ReconciledPayload, UploadChainOffer } from '../../wire/payloads.js'
import type { OutboundFrame } from './ClientConnection.js'
import type { WsTransportOwner } from './WireLifecycle.js'
import type { ProbeOwner, ProbeWire, UpgradeTarget } from './Upgrade.js'
import type { Heartbeat } from './Heartbeat.js'
import { pinnedUploadUrl, type Session } from './Session.js'
import { REQUEST_KIND } from '../../wire/requestKind.js'
import { getHttpBaseUrl } from '../../../utils/getHttpBaseUrl.js'
import { pingDeadline } from '../../wire/pingDeadline.js'
import { UploadChain, pageLeftUploadReason, type UploadChainEnd, type UploadChainOptions } from './UploadChain.js'
import type { WireFetch } from './postWire.js'
import { endOfWire } from './readAnswer.js'
import { onUnopenedEnd } from '../../../workarounds/node22UndiciWebSocketError.js'

type PieceFrame = Extract<DecodedFrame, { tag: typeof TAG.PIECE }>
/** The frames a message completes. */
type ReadFrames = ReceivedFrame[]

/** One WebSocket's frames each way: its sender and the path it measures, its link, which
 *  tells the server what the page read and grants, and the frames that come in pieces.
 *  Once its uploads carry its uplink, its sender's messages go on them. */
class PageSocket {
  readonly sender: SocketSender
  readonly link: WireLink
  readonly ws: WebSocket
  /** Set once: a socket whose uploads failed to open keeps its uplink. */
  private uploadChain: UploadChain | null = null
  private readonly fragments = new Fragments()
  private readonly pair = pairPublishes()
  /** The PIECE of a publish's body whose bytes are the next message: the body every subscriber's wire sends. */
  private bodyPiece: PieceFrame | null = null

  constructor(ws: WebSocket, pingInterval: number, onRoom: () => void) {
    this.ws = ws
    // A closing socket would discard the message with a console error: the replay resends what the page sent.
    const send = (message: Uint8Array<ArrayBuffer>) => {
      if (this.uploadChain?.switched) {
        this.uploadChain.send(message)
      } else if (ws.readyState <= WebSocket.OPEN) {
        ws.send(message)
      }
    }
    this.sender = new SocketSender({ socket: { send }, owner: { onRoom }, pingInterval, gathersData: false })
    this.link = new WireLink(this.sender.path, (frame, urgency) => {
      if (urgency === 'acknowledgement') this.sender.carry(() => frame)
      else this.sender.send(frame)
    })
  }

  /** The tag of the RECONCILED or other frame of the wire's own not yet whole. */
  get heldTag(): number | undefined {
    return this.fragments.heldTag()
  }

  /** Reads a message that arrived at `at`, handing `take` the frames it completes; false where the wire closes. The
   *  RECEIPTs and RECEIPT_REQs of the path go to the link here, and the server's COMMITTED to the sender; `take` gets
   *  the RECEIPTs and RECEIPT_REQs for their channels' rows. */
  read(raw: Uint8Array<ArrayBuffer>, at: number, take: (frame: ReceivedFrame) => void): boolean {
    const { ingress } = this.link
    ingress.arrived(at)
    const read: ReadFrames = []
    try {
      const body = this.bodyPiece
      this.bodyPiece = null
      if (body !== null) {
        ingress.counted(raw.byteLength)
        this.addPiece(body, raw, at, read)
      } else {
        const frames = isOneFrame(raw) ? [raw] : Array.from(messageFrames(raw))
        for (const [i, each] of frames.entries()) {
          if (countsFrontier(each)) ingress.counted(each.byteLength)
          const frame = decode(each)
          if (frame.tag !== TAG.PIECE) this.readFrame(frame, at, read)
          else if (frame.piece.byteLength > 0) this.addPiece(frame, frame.piece, at, read)
          else {
            // A descriptor: the body's own bytes are the next message.
            assertProtocol(i === frames.length - 1 && frame.kind === PIECE_KIND.ROUTED, 'PIECE with no bytes')
            this.bodyPiece = frame
          }
        }
      }
    } catch (err) {
      // A malformed frame of the server's closes the wire, and is also reported as uncaught.
      if (err instanceof ProtocolViolationError) {
        queueMicrotask(() => {
          throw err
        })
      }
      return false
    }
    for (const frame of read) take(frame)
    return true
  }

  /** A frame its pieces complete is read as one that came whole. */
  private addPiece(piece: PieceFrame, bytes: Uint8Array, at: number, read: ReadFrames): void {
    const assembled = this.fragments.add(piece, bytes)
    if (assembled === null) return
    const frame = decode(assembled.frame)
    assertProtocol(assembled.head !== null || !isPublishBody(frame.tag), 'publish body in pieces with no route')
    this.readFrame(frame, at, read, assembled.head)
  }

  private readFrame(
    frame: DecodedFrame,
    at: number,
    read: ReadFrames,
    head: { index: number; seq: number } | null = null,
  ) {
    // A bare READY: the server committed the upgrade onto this socket, which sends all it holds from here. The upgrade
    // takes it too (`Upgrade.takes`).
    if (frame.tag === TAG.READY && frame.payload === null) this.sender.liftEarly()
    else if (frame.tag === TAG.RECEIPT) {
      this.sender.receipt(frame, at)
      if (frame.rows.length === 0) return
    } else if (frame.tag === TAG.RECEIPT_REQ) {
      this.link.ingress.marked(frame.mark, frame.demand !== null)
      if (frame.demand === null) return
    }
    const paired = this.pair(frame, head)
    if (paired !== null) read.push(paired)
  }

  /** The streaming POSTs its uplink moves to, once the server offered them. */
  get uploads(): UploadChain | null {
    return this.uploadChain
  }

  /** Moves its uplink to streaming POSTs, unless the server offered them before. */
  startUploads(options: Omit<UploadChainOptions, 'leaveSocket'>): void {
    if (this.uploadChain !== null) return
    const { ws } = this
    this.uploadChain = new UploadChain({
      ...options,
      leaveSocket: () => {
        if (ws.readyState !== WebSocket.OPEN) return false
        try {
          ws.send(encode.fin())
          return true
        } catch {
          return false
        }
      },
    })
  }

  /** The page left for good: the socket closes after what its sender holds. Uploads that
   *  carry its uplink end with the close, which names the last one. Chromium may have
   *  ended them already, so where they took its uplink, the socket first sends a FIN and
   *  `unacknowledged()`: true where it did. */
  closeForPageHide(unacknowledged: () => Uint8Array<ArrayBuffer>[]): boolean {
    const { uploads, ws } = this
    try {
      this.sender.flush()
      // An upload that fails as it takes the flushed messages ends them all.
      let reason: string | undefined
      if (uploads?.carries) reason = pageLeftUploadReason(uploads.endForPageHide())
      let frames: Uint8Array<ArrayBuffer>[] = []
      if (uploads?.switched && ws.readyState === WebSocket.OPEN) frames = unacknowledged()
      if (frames.length > 0) ws.send(encode.fin())
      for (const frame of frames) ws.send(frame)
      ws.close(WS_CLOSE_PAGE_LEFT, reason)
      return frames.length > 0
    } catch {
      // Ignore errors from closing an already closing socket during unload.
      return false
    } finally {
      this.close()
    }
  }

  /** The connection ends for good. Uploads that carry its uplink end first, and the close
   *  names the last one unless the server confirmed them all within `timeoutMs`. */
  closeForLeave(timeoutMs: number): void {
    this.sender.flush()
    const { uploads, ws } = this
    if (uploads?.carries) {
      void closeAfterUploads(ws, uploads, timeoutMs)
    } else {
      closeSocket(ws)
    }
    this.close()
  }

  close(): void {
    this.sender.close()
    this.fragments.clear()
    this.uploadChain?.abort()
  }
}

type Connecting = { tag: 'connecting'; socket: PageSocket; startedAt: number }
type SocketState = { tag: 'idle' } | Connecting | { tag: 'open'; socket: PageSocket }

const IDLE_SOCKET: SocketState = { tag: 'idle' }

type WsTransportOptions = {
  session: Session
  uploadRequests: WireFetch | null
  owner: WsTransportOwner
}

class WsTransport implements UpgradeTarget {
  readonly type = CHANNEL_TRANSPORT.WS
  readonly carriesReconcileInOpen = false
  readonly rideMs = 0
  heartbeat: Heartbeat | null = null
  /** The transport tracks the probe from opening until it ends or is adopted. The server counts every frame on the
   *  same socket, so adoption keeps its `PageSocket`. */
  private probed: PendingProbe | null = null
  private socket: SocketState = IDLE_SOCKET
  /** The wire the page left, still read until the next takes over; its sender's timers may still send. */
  private abandoned: PageSocket | null = null
  private drainCallbacks: Array<() => void> = []
  private firstPing: 'waiting' | { frame: Uint8Array<ArrayBuffer>; timer: ReturnType<typeof setTimeout> } | null = null
  /** The server's, once a RECONCILED said it, on this wire or on the one an upgrade moves the session from. */
  private pingInterval = CHANNEL_PING_INTERVAL_MIN_MS

  private readonly session: Session
  private readonly uploadRequests: WireFetch | null
  private uploadsRefused = false
  private readonly owner: WsTransportOwner

  constructor({ session, uploadRequests, owner }: WsTransportOptions) {
    this.owner = owner
    this.session = session
    this.uploadRequests = uploadRequests
  }

  /** Read at each connect: the session's URL names its home once the server named it. A relative URL with no page to
   *  resolve it against throws: the socket isn't opened. */
  private wsUrl(): string {
    const url = new URL(this.session.requestUrl(REQUEST_KIND.WS), getHttpBaseUrl())
    url.protocol = url.protocol === 'https:' ? 'wss:' : 'ws:'
    // A WebSocket URL may have no fragment.
    url.hash = ''
    return url.href
  }

  async probe(owner: ProbeOwner, signal: AbortSignal, pingInterval: number): Promise<ProbeWire | null> {
    if (signal.aborted) return null
    this.pingInterval = pingInterval
    let ws: WebSocket
    try {
      ws = new WebSocket(this.wsUrl())
    } catch {
      return null
    }
    ws.binaryType = 'arraybuffer'
    const probe = new PendingProbe(this.pageSocket(ws), owner, (ended) => {
      if (this.probed === ended) this.probed = null
    })
    this.probed = probe
    // Else a socket whose attempt ended stays open till the server answers, keeping a server process alive.
    const onAbort = () => probe.close()
    signal.addEventListener('abort', onAbort, { once: true })
    try {
      if ((await probe.opened()) === false) return null
    } finally {
      signal.removeEventListener('abort', onAbort)
    }
    // Use the latest ping interval in case it changed while the probe opened.
    probe.setPingInterval(this.pingInterval)
    return probe
  }

  adoptProbe({ earlyBytes, uploadChain }: ReadyPayload): void {
    const probed = this.probed
    assert(probed !== null)
    this.probed = null
    const socket = probed.handOver()
    socket.sender.limitEarly(earlyBytes)
    this.setupHandlers(socket, uploadChain)
  }

  start(): void {
    assert(this.socket.tag === 'idle')
    let ws: WebSocket
    try {
      ws = new WebSocket(this.wsUrl())
    } catch {
      this.owner.onTransportClosed(this, { kind: 'lost', unopened: true })
      return
    }
    ws.binaryType = 'arraybuffer'
    const socket: Connecting = {
      tag: 'connecting',
      socket: this.pageSocket(ws),
      startedAt: performance.now(),
    }
    this.socket = socket
    ws.onopen = () => this.adopt(socket)
    onUnopenedEnd(ws, () => this.connectFailed(socket))
  }

  private adopt(socket: Connecting): void {
    if (this.socket !== socket) return
    this.setupHandlers(socket.socket)
    this.owner.onTransportAnswered(this)
    this.owner.onTransportOpen(this, socket.startedAt)
  }

  /** The socket failed before it opened, once. */
  private connectFailed(socket: Connecting): void {
    if (this.socket !== socket) return
    this.socket = IDLE_SOCKET
    this.letGo(socket.socket)
    this.owner.onTransportClosed(this, { kind: 'lost', unopened: true })
  }

  cancelAttempt(): void {
    const socket = this.socket
    if (socket.tag === 'idle') return
    this.socket = IDLE_SOCKET
    this.letGo(socket.socket)
    this.settleDrained()
  }

  private letGoConnecting(): void {
    const socket = this.socket
    if (socket.tag !== 'connecting') return
    this.socket = IDLE_SOCKET
    this.letGo(socket.socket)
  }

  /** Close a cancelled socket before it can send any frames, even if its open event is already queued. */
  private letGo(socket: PageSocket): void {
    const { ws } = socket
    ws.onopen = () => ws.close()
    ws.onmessage = ws.onclose = ws.onerror = null
    socket.close()
    closeSocket(ws)
  }

  attachHeartbeat(heartbeat: Heartbeat): void {
    this.heartbeat = heartbeat
    this.firstPing = 'waiting'
  }

  detachHeartbeat(): void {
    this.heartbeat?.stop()
    this.heartbeat = null
    if (this.firstPing && this.firstPing !== 'waiting') clearTimeout(this.firstPing.timer)
    this.firstPing = null
  }

  drained(): Promise<void> {
    // A socket sends what it buffered before its close, but not what waits in its sender for room.
    if (this.socket.tag !== 'open' || !this.socket.socket.sender.waitingBytes) return Promise.resolve()
    return new Promise((resolve) => this.drainCallbacks.push(resolve))
  }

  private settleDrained(): void {
    for (const cb of this.drainCallbacks.splice(0)) cb()
  }

  private pageSocket(ws: WebSocket): PageSocket {
    const socket: PageSocket = new PageSocket(ws, this.pingInterval, () => this.onRoom(socket))
    return socket
  }

  private setupHandlers(socket: PageSocket, offer?: UploadChainOffer): void {
    const { ws } = socket
    this.socket = { tag: 'open', socket }
    const take = (frame: ReceivedFrame): void => {
      if (frame.tag === TAG.PONG) {
        this.heartbeatOf(socket)?.resetPong()
        this.owner.onTransportPong(frame.ended)
        return
      }
      if (frame.tag === TAG.STREAM_REQUEST_OPEN_ACK) {
        socket.uploads?.acknowledged(frame.uploadIndex)
        return
      }
      // A bare READY: the upgrade committed, so this socket holds the session from here.
      if (frame.tag === TAG.READY && offer !== undefined) {
        if (this.inUse(socket)) this.startUploads(offer)
        offer = undefined
      }
      this.owner.onTransportFrame(frame, this, socket === this.abandoned)
    }
    ws.onmessage = ({ data }: MessageEvent) => {
      const now = performance.now()
      const took = socket.sender.path.took
      this.heartbeatOf(socket)?.noteReceived(now)
      const read = socket.read(new Uint8Array(data as ArrayBuffer), now, take)
      if (!read) {
        ws.close()
      } else if (socket.heldTag === TAG.RECONCILED && socket !== this.abandoned) {
        this.owner.onTransportReconciledPiece(this)
      }
      if (socket.sender.path.took > took) this.heartbeatOf(socket)?.noteConfirmed(now)
    }
    ws.onclose = ({ code, reason }: CloseEvent) => {
      socket.close()
      if (!this.inUse(socket)) return
      this.socket = IDLE_SOCKET
      this.settleDrained()
      // The server encodes a refusal in the close reason.
      if (code === WS_CLOSE_REFUSED) this.owner.onTransportClosed(this, endOfWire(reason))
      else if (code === WS_CLOSE_WIRE_VERSION) this.owner.onTransportClosed(this, { kind: 'wrong-wire-version' })
      else this.owner.onTransportClosed(this)
    }
    ws.onerror = () => {}
  }

  /** The heartbeat of `socket`'s wire; none once the page left that socket, which says
   *  nothing of the wire in use. */
  private heartbeatOf(socket: PageSocket): Heartbeat | null {
    if (!this.inUse(socket)) return null
    return this.heartbeat
  }

  /** Whether `socket`'s wire is the one in use: open, and not left by the page. */
  private inUse(socket: PageSocket): boolean {
    return this.socket.tag === 'open' && this.socket.socket === socket
  }

  /** Room freed on the live wire, for what its channels queued. */
  private onRoom(socket: PageSocket): void {
    if (this.socket.tag !== 'open' || this.socket.socket !== socket) return
    if (socket.sender.waitingBytes === 0) this.settleDrained()
    this.owner.onTransportHeadroom(this)
  }

  hasWire(): boolean {
    return this.socket.tag === 'open'
  }

  isConnecting(): boolean {
    return this.socket.tag === 'connecting'
  }

  sendFrame({ kind, frame }: OutboundFrame): void {
    const socket = this.socket
    assert(socket.tag === 'open')
    const { sender } = socket.socket
    if (kind === 'acknowledgement') sender.carry(() => frame)
    else sender.send(frame)
    if (this.firstPing && this.firstPing !== 'waiting') this.flushFirstPing()
  }

  takes(ix: number, ahead = 0): boolean {
    assert(this.pageSocketNow)
    return this.pageSocketNow.sender.takes(ix, ahead)
  }

  takesLossy(ix: number, bytes: number): boolean {
    assert(this.pageSocketNow)
    return this.pageSocketNow.sender.takesLossy(ix, bytes)
  }

  waitsForRoom(): void {
    this.pageSocketNow?.sender.waitsForRoom()
  }

  private get pageSocketNow(): PageSocket | null {
    return this.socket.tag === 'idle' ? null : this.socket.socket
  }

  get link(): WireLink {
    assert(this.pageSocketNow)
    return this.pageSocketNow.link
  }

  /** What its socket holds unsent, and what its sender hasn't handed it. */
  bufferedAmount(): number {
    const socket = this.socket
    if (socket.tag === 'idle') return 0
    const { sender, ws } = socket.socket
    if (socket.tag === 'connecting') return sender.unhandedBytes
    return ws.bufferedAmount + sender.unhandedBytes
  }

  /** What waits behind the rest of a frame, which goes whole. */
  dropQueued(ix: number): void {
    this.pageSocketNow?.sender.dropWaitingFrom(ix, 'start')
  }

  abandonActiveTransport(): void {
    const socket = this.socket
    if (socket.tag !== 'open') return
    const { socket: pageSocket } = socket
    const { ws } = pageSocket
    this.socket = IDLE_SOCKET
    this.closeAbandonedTransport()
    pageSocket.uploads?.abort()
    this.abandoned = pageSocket
    ws.onopen = ws.onerror = null
    ws.onclose = () => pageSocket.close()
    this.settleDrained()
  }

  closeAbandonedTransport(): void {
    const socket = this.abandoned
    if (!socket) return
    this.abandoned = null
    socket.ws.onmessage = socket.ws.onclose = null
    socket.close()
    closeSocket(socket.ws)
  }

  applyReconciledSettings(ctrl: ReconciledPayload): void {
    assert(this.pageSocketNow) // a RECONCILED came on its wire
    this.pingInterval = ctrl.pingInterval
    this.pageSocketNow.sender.setPingInterval(this.pingInterval)
    this.probed?.setPingInterval(this.pingInterval)
    if (ctrl.uploadChain !== undefined) this.startUploads(ctrl.uploadChain)
  }

  private startUploads({ id, home }: UploadChainOffer): void {
    const state = this.socket
    const requests = this.uploadRequests
    if (state.tag !== 'open' || requests === null || this.uploadsRefused) return
    const { socket } = state
    const url = pinnedUploadUrl(socket.ws.url, home)
    socket.startUploads({
      id,
      requests: { ...requests, url: () => url },
      openTimeoutMs: pingDeadline(this.pingInterval, CHANNEL_TRANSPORT.WS),
      onEnded: (end) => this.uploadsEnded(socket, end),
    })
  }

  private uploadsEnded(socket: PageSocket, end: UploadChainEnd): void {
    if (!this.inUse(socket)) return
    if (end.kind !== 'wrong-wire-version' && end.sticky) this.uploadsRefused = true
    // Uploads that never took the uplink leave it on the socket.
    if (end.kind === 'probe-failed') return
    this.abandonActiveTransport()
    if (end.kind === 'wire-lost') return this.owner.onTransportClosed(this, { kind: 'lost' })
    this.owner.onTransportClosed(this, { kind: end.kind })
  }

  /** The page leaves for good: so does the wire it left, where uploads carried its
   *  uplink. True where it sent what the server hasn't acknowledged. */
  private abandonedPageLeft(): boolean {
    const abandoned = this.abandoned
    if (!abandoned?.uploads?.switched) return false
    this.abandoned = null
    abandoned.ws.onmessage = abandoned.ws.onclose = null
    return abandoned.closeForPageHide(() => this.owner.unacknowledged())
  }

  sendPing(frame: Uint8Array<ArrayBuffer>, now = false): void {
    if (now) this.flushFirstPing()
    if (now || this.firstPing !== 'waiting') return this.sendPingFrame(frame)
    // The first heartbeat can share the controls queued with the first downlink frames.
    this.firstPing = { frame, timer: setTimeout(this.flushFirstPing) }
  }

  private readonly flushFirstPing = (): void => {
    const first = this.firstPing
    if (first === null || first === 'waiting') return
    clearTimeout(first.timer)
    this.firstPing = null
    this.sendPingFrame(first.frame)
  }

  private sendPingFrame(frame: Uint8Array<ArrayBuffer>): void {
    const socket = this.socket
    if (socket.tag !== 'open' || socket.socket.ws.readyState !== WebSocket.OPEN) return
    socket.socket.sender.send(frame)
  }

  dispose(reason?: 'pageLeft'): boolean {
    this.letGoConnecting()
    // A socket sends what it was handed before its close.
    this.probed?.dispose()
    const socket = this.socket
    this.socket = IDLE_SOCKET
    let told = false
    if (socket.tag === 'open') {
      const { socket: pageSocket } = socket
      const { ws } = pageSocket
      ws.onopen = ws.onmessage = ws.onerror = ws.onclose = null
      if (reason === 'pageLeft') {
        told = pageSocket.closeForPageHide(() => this.owner.unacknowledged())
      } else {
        pageSocket.closeForLeave(pingDeadline(this.pingInterval, CHANNEL_TRANSPORT.WS))
      }
    }
    if (reason === 'pageLeft') {
      const abandonedTold = this.abandonedPageLeft()
      // The wire it left holds the page's last attempt only where no socket opened since.
      if (socket.tag !== 'open') told = abandonedTold
    }
    this.closeAbandonedTransport()
    this.settleDrained()
    return told
  }
}

async function closeAfterUploads(ws: WebSocket, uploads: UploadChain, timeoutMs: number): Promise<void> {
  const { finalIndex, verified } = await uploads.finish(timeoutMs)
  let reason: string | undefined
  if (!verified) reason = pageLeftUploadReason(finalIndex)
  try {
    ws.close(WS_CLOSE_PAGE_LEFT, reason)
  } catch {}
}

/** A WebSocket and its `PageSocket`, the probe's own till the transport adopts them. Once open, it reports to `owner`. */
class PendingProbe implements ProbeWire {
  private phase: 'opening' | 'reporting' | 'adopted' | 'ended' = 'opening'
  private readonly openResult: Deferred<boolean>
  private readonly socket: PageSocket
  private readonly owner: ProbeOwner
  private readonly onEnded: (probe: PendingProbe) => void

  constructor(socket: PageSocket, owner: ProbeOwner, onEnded: (probe: PendingProbe) => void) {
    const { ws } = socket
    this.socket = socket
    this.owner = owner
    this.onEnded = onEnded
    this.openResult = createDeferred<boolean>()
    ws.onmessage = ({ data }: MessageEvent) => {
      if (!socket.read(new Uint8Array(data as ArrayBuffer), performance.now(), this.take)) ws.close()
    }
    onUnopenedEnd(ws, () => this.end())
    ws.onopen = () => {
      ws.onclose = () => {
        const wasReporting = this.phase === 'reporting'
        this.end()
        if (wasReporting) owner.onProbeClosed()
      }
      ws.onerror = () => {}
      this.openResult.resolve(true)
    }
  }

  /** Whether the socket opened before it ended. READY proves the wire before the barrier goes. */
  async opened(): Promise<boolean> {
    const opened = await this.openResult.promise
    // The socket may have closed since the open event.
    if (opened === false || this.phase === 'ended') {
      this.end()
      return false
    }
    this.phase = 'reporting'
    return true
  }

  /** The transport takes its socket: the probe owns nothing from here on. */
  handOver(): PageSocket {
    assert(this.phase === 'reporting')
    this.phase = 'adopted'
    return this.socket
  }

  ping(): void {
    this.send(encode.ping())
  }

  send(frame: Uint8Array<ArrayBuffer>): void {
    this.socket.sender.send(frame)
  }

  close(): void {
    if (this.phase !== 'adopted') this.end()
  }

  setPingInterval(pingInterval: number): void {
    this.socket.sender.setPingInterval(pingInterval)
  }

  /** The transport went: what its sender holds goes out, and it ends telling its owner nothing. */
  dispose(): void {
    this.socket.sender.flush()
    this.end()
  }

  private readonly take = (frame: ReceivedFrame): void => {
    if (this.phase !== 'reporting') return
    if (frame.tag === TAG.PONG) this.owner.onProbePong()
    else this.owner.onProbeFrame(frame)
  }

  /** Ends the probe if its socket fails to open or closes, or if the upgrade or transport lets it go. */
  private end(): void {
    if (this.phase === 'ended') return
    this.phase = 'ended'
    const { ws } = this.socket
    ws.onopen = ws.onmessage = ws.onerror = ws.onclose = null
    this.openResult.resolve(false)
    this.socket.close()
    this.onEnded(this)
    closeSocket(ws)
  }
}

function closeSocket(ws: WebSocket): void {
  try {
    ws.close()
  } catch {}
}
