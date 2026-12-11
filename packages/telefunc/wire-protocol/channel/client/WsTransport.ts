export { WsTransport }

import { assert } from '../../../utils/assert.js'
import { createDeferred, type Deferred } from '../../../utils/createDeferred.js'
import {
  CHANNEL_PING_INTERVAL_MIN_MS,
  CHANNEL_TRANSPORT,
  WS_CLOSE_PAGE_LEFT,
  WS_CLOSE_REFUSED,
  WS_CLOSE_WIRE_VERSION,
  WS_PROBE_TIMEOUT_MS,
} from '../../constants.js'
import { countsFrontier } from '../../flowControl/PathEstimate.js'
import { PIECE_KIND, decode, encode, isOneFrame, messageFrames, type DecodedFrame } from '../../wire/frame.js'
import { Fragments } from '../../wire/fragments.js'
import { ProtocolViolationError, assertProtocol } from '../../wire/protocolViolation.js'
import { SocketSender } from '../../wire/SocketSender.js'
import { TAG, isPublishBody } from '../../wire/tags.js'
import { pairPublishes, type ReceivedFrame } from './pairPublishes.js'
import { WireLink } from './WireLink.js'
import type { ReconciledPayload } from '../../wire/payloads.js'
import type { OutboundFrame } from './ClientConnection.js'
import type { TransportOwner } from './WireLifecycle.js'
import type { ProbeOwner, ProbeWire, UpgradeTarget } from './Upgrade.js'
import type { Heartbeat } from './Heartbeat.js'
import { pinnedUploadUrl, type Session } from './Session.js'
import { REQUEST_KIND } from '../../wire/requestKind.js'
import { getHttpBaseUrl } from '../../../utils/getHttpBaseUrl.js'
import { pingDeadline } from '../../wire/pingDeadline.js'
import { UploadChain, pageLeftUploadReason, type UploadChainEnd, type UploadChainOptions } from './UploadChain.js'
import type { WireRequests } from './postWire.js'
import { endOfWire } from './readAnswer.js'
import { onUnopenedEnd } from '../../../workarounds/node22UndiciWebSocketError.js'

type PieceFrame = Extract<DecodedFrame, { tag: typeof TAG.PIECE }>
/** The frames a message completes, each with its bytes. */
type ReadFrames = { frame: ReceivedFrame; bytes: number }[]

/** One WebSocket's frames each way: its sender and the path it measures, its link, which tells the server what the page
 *  read and grants, and the frames that come in pieces. Once its uploads carry its uplink, its sender's messages go on
 *  them. */
class PageSocket {
  readonly sender: SocketSender
  readonly link: WireLink
  readonly wsUrl: string
  private readonly ws: WebSocket
  /** Set once: a socket whose uploads failed to open keeps its uplink. */
  private uploads: UploadChain | null = null
  private readonly fragments = new Fragments()
  private readonly pair = pairPublishes()
  /** The PIECE of a publish's body whose bytes are the next message: the body every subscriber's wire sends. */
  private bodyPiece: PieceFrame | null = null

  constructor(ws: WebSocket, wsUrl: string, pingInterval: number, onRoom: () => void) {
    this.ws = ws
    this.wsUrl = wsUrl
    // A closing socket would discard the message with a console error: the replay resends what the page sent.
    const send = (message: Uint8Array<ArrayBuffer>) => {
      if (this.uploads?.switched) this.uploads.send(message)
      else if (ws.readyState <= WebSocket.OPEN) ws.send(message)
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
   *  RECEIPTs and RECEIPT_REQs of the path go to the link here; `take` gets them for their channels' rows. */
  read(raw: Uint8Array<ArrayBuffer>, at: number, take: (frame: ReceivedFrame, bytes: number) => void): boolean {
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
          if (frame.tag !== TAG.PIECE) this.readFrame(frame, each.byteLength, at, read)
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
    for (const { frame, bytes } of read) take(frame, bytes)
    return true
  }

  /** A frame its pieces complete is read as one that came whole. */
  private addPiece(piece: PieceFrame, bytes: Uint8Array, at: number, read: ReadFrames): void {
    const assembled = this.fragments.add(piece, bytes)
    if (assembled === null) return
    const frame = decode(assembled.frame)
    assertProtocol(assembled.head !== null || !isPublishBody(frame.tag), 'publish body in pieces with no route')
    this.readFrame(frame, assembled.frame.byteLength, at, read, assembled.head)
  }

  private readFrame(
    frame: DecodedFrame,
    bytes: number,
    at: number,
    read: ReadFrames,
    head: { index: number; seq: number } | null = null,
  ) {
    if (frame.tag === TAG.RECEIPT) {
      this.sender.receipt(frame, at)
      if (frame.rows.length === 0) return
    } else if (frame.tag === TAG.RECEIPT_REQ) {
      this.link.ingress.marked(frame.mark, frame.demand !== null)
      if (frame.demand === null) return
    }
    const paired = this.pair(frame, head)
    if (paired !== null) read.push({ frame: paired, bytes })
  }

  /** Moves its uplink to streaming POSTs, unless the server offered them before. */
  startUploads(options: Omit<UploadChainOptions, 'leaveSocket'>): void {
    if (this.uploads !== null) return
    const { ws } = this
    this.uploads = new UploadChain({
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

  ackUpload(index: number): void {
    this.uploads?.acknowledged(index)
  }

  /** What its uploads hold unsent. */
  get uploadQueuedBytes(): number {
    return this.uploads === null ? 0 : this.uploads.liveQueuedBytes
  }

  /** Whether its uploads took its uplink, which then never comes back to the socket. */
  get uploadsSwitched(): boolean {
    return this.uploads !== null && this.uploads.switched
  }

  abortUploads(): void {
    this.uploads?.abort()
  }

  /** The page left for good. Uploads that carry its uplink end with the close, which names the last one. */
  closeForPageHide(): void {
    const { uploads } = this
    if (uploads?.carries) {
      this.sender.flush()
      // An upload that fails as it takes the flushed messages ends them all.
      if (uploads.carries) return this.ws.close(WS_CLOSE_PAGE_LEFT, pageLeftUploadReason(uploads.endForPageHide()))
    }
    uploads?.abort()
    this.ws.close(WS_CLOSE_PAGE_LEFT)
  }

  /** The connection ends for good. Uploads that carry its uplink end first, and the close names the last one unless
   *  the server confirmed them all within `timeoutMs`. */
  closeForLeave(timeoutMs: number): void {
    this.sender.flush()
    const { uploads } = this
    if (uploads?.carries) void closeAfterUploads(this.ws, uploads, timeoutMs)
    else {
      try {
        this.ws.close(WS_CLOSE_PAGE_LEFT)
      } catch {}
    }
    this.close()
  }

  close(): void {
    this.sender.close()
    this.fragments.clear()
    this.uploads?.abort()
  }
}

type Connecting = { tag: 'connecting'; ws: WebSocket; socket: PageSocket; startedAt: number }
type SocketState = { tag: 'idle' } | Connecting | { tag: 'open'; ws: WebSocket; socket: PageSocket }

const IDLE_SOCKET: SocketState = { tag: 'idle' }

type WsTransportOptions = {
  session: Session
  uploadRequests?: Omit<WireRequests, 'url'> | null
  owner: TransportOwner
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
  private abandoned: { ws: WebSocket; socket: PageSocket; usedUploads: boolean } | null = null
  private drainCallbacks: Array<() => void> = []
  private firstPing: 'waiting' | { frame: Uint8Array<ArrayBuffer>; timer: ReturnType<typeof setTimeout> } | null = null
  /** The server's, once a RECONCILED said it. */
  private pingInterval = CHANNEL_PING_INTERVAL_MIN_MS

  private readonly session: Session
  private readonly uploadRequests: Omit<WireRequests, 'url'> | null
  private uploadsRefused = false
  private readonly owner: TransportOwner

  constructor({ session, uploadRequests = null, owner }: WsTransportOptions) {
    this.owner = owner
    this.session = session
    this.uploadRequests = uploadRequests
    // React Native has a `window` without `addEventListener`.
    globalThis.addEventListener?.('pagehide', this.onPageHide)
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

  /** A page that leaves for good says so in its sockets' close code, and opens none it was opening; one kept in the
   *  back/forward cache keeps them. */
  private readonly onPageHide = (event: PageTransitionEvent): void => {
    if (event.persisted) return
    this.letGoConnecting()
    try {
      if (this.socket.tag === 'open') this.socket.socket.closeForPageHide()
    } catch {}
    this.probed?.pageLeft()
    this.abandonedPageLeft()
  }

  async probe(owner: ProbeOwner, signal: AbortSignal): Promise<ProbeWire | null> {
    if (signal.aborted) return null
    let ws: WebSocket
    let url: string
    try {
      url = this.wsUrl()
      ws = new WebSocket(url)
    } catch {
      return null
    }
    ws.binaryType = 'arraybuffer'
    const probe = new PendingProbe(ws, this.pageSocket(ws, url), owner, (ended) => {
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

  adoptProbe(): void {
    const probed = this.probed
    assert(probed !== null)
    this.probed = null
    const { ws, socket } = probed.handOver()
    this.setupHandlers(ws, socket)
  }

  start(): void {
    assert(this.socket.tag === 'idle')
    let ws: WebSocket
    let url: string
    try {
      url = this.wsUrl()
      ws = new WebSocket(url)
    } catch {
      this.owner.onTransportClosed(this, { kind: 'lost', unopened: true })
      return
    }
    ws.binaryType = 'arraybuffer'
    const socket: Connecting = { tag: 'connecting', ws, socket: this.pageSocket(ws, url), startedAt: performance.now() }
    this.socket = socket
    ws.onopen = () => this.adopt(socket)
    onUnopenedEnd(ws, () => this.connectFailed(socket))
  }

  private adopt(socket: Connecting): void {
    if (this.socket !== socket) return
    this.setupHandlers(socket.ws, socket.socket)
    this.owner.onTransportAnswered(this)
    this.owner.onTransportOpen(this, socket.startedAt)
  }

  /** The socket failed before it opened, once. */
  private connectFailed(socket: Connecting): void {
    if (this.socket !== socket) return
    this.socket = IDLE_SOCKET
    this.letGo(socket)
    this.owner.onTransportClosed(this, { kind: 'lost', unopened: true })
  }

  cancelAttempt(): void {
    const socket = this.socket
    if (socket.tag === 'idle') return
    this.socket = IDLE_SOCKET
    this.letGo(socket)
    this.settleDrained()
  }

  private letGoConnecting(): void {
    const socket = this.socket
    if (socket.tag !== 'connecting') return
    this.socket = IDLE_SOCKET
    this.letGo(socket)
  }

  /** Close a cancelled socket before it can send any frames, even if its open event is already queued. */
  private letGo({ ws, socket }: { ws: WebSocket; socket: PageSocket }): void {
    ws.onopen = () => ws.close()
    ws.onmessage = ws.onclose = ws.onerror = null
    socket.close()
    try {
      ws.close()
    } catch {}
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

  private pageSocket(ws: WebSocket, wsUrl: string): PageSocket {
    const socket: PageSocket = new PageSocket(ws, wsUrl, this.pingInterval, () => this.onRoom(socket))
    return socket
  }

  private setupHandlers(ws: WebSocket, socket: PageSocket): void {
    this.socket = { tag: 'open', ws, socket }
    const take = (frame: ReceivedFrame, byteLength: number): void => {
      if (frame.tag === TAG.PONG) {
        this.heartbeatOf(ws)?.resetPong()
        this.owner.onTransportPong(frame.ended)
      } else if (frame.tag === TAG.STREAM_REQUEST_OPEN_ACK) {
        socket.ackUpload(frame.uploadIndex)
      } else {
        this.owner.onTransportFrame(frame, this, byteLength, ws === this.abandoned?.ws)
      }
    }
    ws.onmessage = ({ data }: MessageEvent) => {
      const now = performance.now()
      const took = socket.sender.path.took
      this.heartbeatOf(ws)?.noteReceived(now)
      if (!socket.read(new Uint8Array(data as ArrayBuffer), now, take)) ws.close()
      else if (socket.heldTag === TAG.RECONCILED && ws !== this.abandoned?.ws)
        this.owner.onTransportReconciledPiece(this)
      if (socket.sender.path.took > took) this.heartbeatOf(ws)?.noteConfirmed(now)
    }
    ws.onclose = ({ code, reason }: CloseEvent) => {
      socket.close()
      if (this.socket.tag !== 'open' || this.socket.ws !== ws) return
      this.socket = IDLE_SOCKET
      this.settleDrained()
      // The server encodes a refusal in the close reason.
      if (code === WS_CLOSE_REFUSED) this.owner.onTransportClosed(this, endOfWire(reason))
      else if (code === WS_CLOSE_WIRE_VERSION) this.owner.onTransportClosed(this, { kind: 'wrong-wire-version' })
      else this.owner.onTransportClosed(this)
    }
    ws.onerror = () => {}
  }

  /** The heartbeat of `ws`'s wire; none once the page left that socket, which then says nothing of the wire in use. */
  private heartbeatOf(ws: WebSocket): Heartbeat | null {
    return this.socket.tag === 'open' && this.socket.ws === ws ? this.heartbeat : null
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

  /** What its socket or its uploads hold unsent, and what its sender hasn't handed them. */
  bufferedAmount(): number {
    const socket = this.socket
    if (socket.tag === 'idle') return 0
    const buffered = socket.tag === 'open' ? socket.ws.bufferedAmount : 0
    return buffered + socket.socket.uploadQueuedBytes + socket.socket.sender.unhandedBytes
  }

  /** What waits behind the rest of a frame, which goes whole. */
  dropQueued(ix: number): void {
    this.pageSocketNow?.sender.dropWaitingFrom(ix, 'start')
  }

  abandonActiveTransport(): void {
    const socket = this.socket
    if (socket.tag !== 'open') return
    const { ws, socket: pageSocket } = socket
    this.socket = IDLE_SOCKET
    this.closeAbandonedTransport()
    pageSocket.abortUploads()
    const usedUploads = pageSocket.uploadsSwitched
    this.abandoned = { ws, socket: pageSocket, usedUploads }
    ws.onopen = ws.onerror = null
    if (usedUploads) {
      ws.onclose = ({ code, reason }) => {
        ws.onclose = null
        pageSocket.close()
        if (code !== WS_CLOSE_REFUSED) return
        const end = endOfWire(reason)
        if (end?.kind === 'session-ended' || end?.kind === 'frame-refused') this.owner.onAbandonedRefusal(end)
      }
    } else {
      ws.onclose = () => pageSocket.close()
    }
    this.settleDrained()
  }

  closeAbandonedTransport(): void {
    if (!this.abandoned) return
    const { ws, socket } = this.abandoned
    this.abandoned = null
    ws.onmessage = ws.onclose = null
    socket.close()
    try {
      ws.close()
    } catch {}
  }

  applyReconciledSettings(ctrl: ReconciledPayload): void {
    assert(this.pageSocketNow) // a RECONCILED came on its wire
    this.pingInterval = ctrl.pingInterval
    this.pageSocketNow.sender.setPingInterval(this.pingInterval)
    this.probed?.setPingInterval(this.pingInterval)
    if (ctrl.uploadChain !== undefined) this.startUploads(ctrl.uploadChain)
  }

  private startUploads({ id, home }: NonNullable<ReconciledPayload['uploadChain']>): void {
    const state = this.socket
    const requests = this.uploadRequests
    if (state.tag !== 'open' || requests === null || this.uploadsRefused) return
    const { socket } = state
    const url = pinnedUploadUrl(socket.wsUrl, home)
    socket.startUploads({
      id,
      requests: { ...requests, url: () => url },
      openTimeoutMs: pingDeadline(this.pingInterval, CHANNEL_TRANSPORT.WS),
      onEnded: (end) => this.uploadsEnded(socket, end),
    })
  }

  private uploadsEnded(socket: PageSocket, end: UploadChainEnd): void {
    const state = this.socket
    if (state.tag !== 'open' || state.socket !== socket) return
    if (end.kind !== 'wrong-wire-version' && end.sticky) this.uploadsRefused = true
    // Uploads that never took the uplink leave it on the socket.
    if (end.kind === 'probe-failed') return
    this.abandonActiveTransport()
    this.owner.onTransportClosed(this, { kind: end.kind === 'wire-lost' ? 'lost' : end.kind })
  }

  /** The page leaves for good: so does the wire it left, where uploads carried its uplink. */
  private abandonedPageLeft(): void {
    const abandoned = this.abandoned
    if (!abandoned?.usedUploads || abandoned.ws.readyState !== WebSocket.OPEN) return
    abandoned.ws.close(WS_CLOSE_PAGE_LEFT)
    this.closeAbandonedTransport()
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
    if (socket.tag !== 'open' || socket.ws.readyState !== WebSocket.OPEN) return
    socket.socket.sender.send(frame)
  }

  dispose(mode: 'leave' | 'switch' = 'leave'): void {
    globalThis.removeEventListener?.('pagehide', this.onPageHide)
    this.letGoConnecting()
    // A socket sends what it was handed before its close.
    this.probed?.discard()
    const socket = this.socket
    this.socket = IDLE_SOCKET
    if (socket.tag === 'open') {
      assert(mode === 'leave')
      const { ws } = socket
      ws.onopen = ws.onmessage = ws.onerror = ws.onclose = null
      socket.socket.closeForLeave(pingDeadline(this.pingInterval, CHANNEL_TRANSPORT.WS))
    }
    if (mode === 'leave') this.abandonedPageLeft()
    this.closeAbandonedTransport()
    this.settleDrained()
  }
}

async function closeAfterUploads(ws: WebSocket, uploads: UploadChain, timeoutMs: number): Promise<void> {
  const { finalIndex, outcome } = await uploads.finish(timeoutMs)
  try {
    if (outcome === 'verified') ws.close(WS_CLOSE_PAGE_LEFT)
    else ws.close(WS_CLOSE_PAGE_LEFT, pageLeftUploadReason(finalIndex))
  } catch {}
}

/** A WebSocket and its `PageSocket`, the probe's own till the transport adopts them. Once open, it reports to `owner`. */
class PendingProbe implements ProbeWire {
  private phase: 'opening' | 'reporting' | 'adopted' | 'ended' = 'opening'
  private readonly openResult: Deferred<boolean>
  private readonly timer: ReturnType<typeof setTimeout>
  private readonly ws: WebSocket
  private readonly socket: PageSocket
  private readonly owner: ProbeOwner
  private readonly onEnded: (probe: PendingProbe) => void

  constructor(ws: WebSocket, socket: PageSocket, owner: ProbeOwner, onEnded: (probe: PendingProbe) => void) {
    this.ws = ws
    this.socket = socket
    this.owner = owner
    this.onEnded = onEnded
    this.openResult = createDeferred<boolean>()
    this.timer = setTimeout(() => this.openResult.resolve(false), WS_PROBE_TIMEOUT_MS)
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

  /** Whether the socket opened in time. READY proves the wire before the barrier goes. */
  async opened(): Promise<boolean> {
    const opened = await this.openResult.promise
    clearTimeout(this.timer)
    // The socket may have closed since the open event.
    if (opened === false || this.phase === 'ended') {
      this.end()
      return false
    }
    this.phase = 'reporting'
    return true
  }

  /** The transport takes its socket: the probe owns nothing from here on. */
  handOver(): { ws: WebSocket; socket: PageSocket } {
    assert(this.phase === 'reporting')
    this.phase = 'adopted'
    return { ws: this.ws, socket: this.socket }
  }

  ping(): void {
    this.send(encode.ping())
  }

  send(frame: Uint8Array<ArrayBuffer>): void {
    try {
      this.socket.sender.send(frame)
    } catch {
      // Socket died between the open event and this send — `onProbeClosed` aborts the attempt.
    }
  }

  close(): void {
    if (this.phase !== 'adopted') this.end()
  }

  setPingInterval(pingInterval: number): void {
    this.socket.sender.setPingInterval(pingInterval)
  }

  /** The page left for good: its socket says so, and its close ends it. */
  pageLeft(): void {
    try {
      this.ws.close(WS_CLOSE_PAGE_LEFT)
    } catch {}
  }

  /** The transport went: what its sender holds goes out, and it ends telling its owner nothing. */
  discard(): void {
    const { ws } = this
    ws.onopen = ws.onmessage = ws.onerror = ws.onclose = null
    this.socket.sender.flush()
    this.pageLeft()
    this.end()
  }

  private readonly take = (frame: ReceivedFrame, byteLength: number): void => {
    if (this.phase !== 'reporting') return
    if (frame.tag === TAG.PONG) this.owner.onProbePong()
    else this.owner.onProbeFrame(frame, byteLength)
  }

  /** Ends the probe if its socket fails to open or closes, or if the upgrade or transport lets it go. */
  private end(): void {
    if (this.phase === 'ended') return
    this.phase = 'ended'
    this.ws.onopen = this.ws.onmessage = this.ws.onerror = this.ws.onclose = null
    clearTimeout(this.timer)
    this.openResult.resolve(false)
    this.socket.close()
    this.onEnded(this)
    try {
      this.ws.close()
    } catch {}
  }
}
