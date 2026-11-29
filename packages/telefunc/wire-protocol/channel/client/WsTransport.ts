export { WsTransport }

import { assert } from '../../../utils/assert.js'
import { createDeferred, type Deferred } from '../../../utils/createDeferred.js'
import {
  CHANNEL_PING_INTERVAL_MIN_MS,
  CHANNEL_TRANSPORT,
  LOSSY_CONFIRM_SLACK_MS,
  WIRE_QUEUE_DELAY_MS,
  WS_CLOSE_PAGE_LEFT,
  WS_CLOSE_REFUSED,
  WS_CLOSE_WIRE_VERSION,
  WS_PROBE_TIMEOUT_MS,
} from '../../constants.js'
import { PieceSender } from '../../flowControl/pieces.js'
import { ClientHeadroom, type ClientHeadroomOwner } from '../../flowControl/client/ClientHeadroom.js'
import { ClientPieceReceiver } from '../../flowControl/client/ClientPieceReceiver.js'
import { Uplink } from '../../flowControl/client/Uplink.js'
import { Downlink } from '../../flowControl/client/Downlink.js'
import {
  decode,
  encode,
  isOneFrame,
  messageFrames,
  stampWindowHold,
  withTook,
  type DecodedFrame,
} from '../../wire/frame.js'
import { TAG, isSequencedTag } from '../../wire/tags.js'
import { readU16 } from '../../wire/header.js'
import { pairPublishes } from './pairPublishes.js'
import type { ReconciledPayload } from '../../wire/payloads.js'
import type { OutboundFrame } from './ClientConnection.js'
import type { TransportOwner } from './WireLifecycle.js'
import type { ProbeOwner, ProbeWire, UpgradeTarget } from './Upgrade.js'
import type { Heartbeat } from './Heartbeat.js'
import { getWireUrl, pinnedUploadUrl } from './getSessionUrl.js'
import { pingDeadline } from '../../wire/pingDeadline.js'
import { UploadChain, pageLeftUploadReason, type UploadChainEnd } from './UploadChain.js'
import type { WireRequests } from './postWire.js'
import { endOfWire } from './readAnswer.js'
import { onUnopenedEnd } from '../../../workarounds/node22UndiciWebSocketError.js'

/** What a WebSocket's frames go through, each way; the server's `WirePieces` holds its headroom and receiver. */
type WirePieces = {
  wsUrl: string
  uploads: UploadChain | 'none' | 'declined'
  uplink: Uplink
  downlink: Downlink
  headroom: ClientHeadroom
  sender: PieceSender
  receiver: ClientPieceReceiver
  pair: ReturnType<typeof pairPublishes>
}

type Connecting = { tag: 'connecting'; ws: WebSocket; pieces: WirePieces; startedAt: number }
type SocketState = { tag: 'idle' } | Connecting | { tag: 'open'; ws: WebSocket; pieces: WirePieces }

const IDLE_SOCKET: SocketState = { tag: 'idle' }

type WsTransportOptions = {
  telefuncUrl: string
  uploadRequests?: Omit<WireRequests, 'url'> | null
  owner: TransportOwner
}

class WsTransport implements UpgradeTarget, ClientHeadroomOwner {
  readonly type = CHANNEL_TRANSPORT.WS
  readonly carriesReconcileInOpen = false
  readonly batched = false
  heartbeat: Heartbeat | null = null
  /** The probe its PONG proved, till the transport adopts it or it ends: the server counts every frame its socket
   *  carries, so adoption keeps its pieces. */
  private probed: PendingProbe | null = null
  private socket: SocketState = IDLE_SOCKET
  /** The wire the page left, still read until the next takes over; its headroom's timers may still send. */
  private abandoned: { ws: WebSocket; headroom: ClientHeadroom; usedUploads: boolean } | null = null
  private drainCallbacks: Array<() => void> = []
  private firstPing: 'waiting' | { frame: Uint8Array<ArrayBuffer>; timer: ReturnType<typeof setTimeout> } | null = null
  /** The server's, once a RECONCILED said it. */
  private pingInterval = CHANNEL_PING_INTERVAL_MIN_MS

  private readonly telefuncUrl: string
  private readonly uploadRequests: Omit<WireRequests, 'url'> | null
  private uploadsRefused = false
  private readonly owner: TransportOwner

  constructor({ telefuncUrl, uploadRequests = null, owner }: WsTransportOptions) {
    this.owner = owner
    this.telefuncUrl = telefuncUrl
    this.uploadRequests = uploadRequests
    // React Native has a `window` without `addEventListener`.
    globalThis.addEventListener?.('pagehide', this.onPageHide)
  }

  /** Read at each connect: the session's URL names its home once the server named it. */
  private wsUrl(): string {
    const base = typeof window === 'undefined' ? undefined : window.location.href
    const url = new URL(getWireUrl(this.telefuncUrl), base)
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
      if (this.socket.tag === 'open') {
        const { ws, pieces } = this.socket
        const { uploads } = pieces
        if (uploads instanceof UploadChain && uploads.carries) {
          pieces.sender.flush()
          if (uploads.carries) ws.close(WS_CLOSE_PAGE_LEFT, pageLeftUploadReason(uploads.endForPageHide()))
          else ws.close(WS_CLOSE_PAGE_LEFT)
        } else {
          if (uploads instanceof UploadChain) uploads.abort()
          ws.close(WS_CLOSE_PAGE_LEFT)
        }
      }
    } catch {}
    this.probed?.pageLeft()
    this.abandonedPageLeft()
  }

  async probe(owner: ProbeOwner): Promise<ProbeWire | null> {
    let ws: WebSocket
    let url: string
    try {
      url = this.wsUrl()
      ws = new WebSocket(url)
    } catch {
      return null
    }
    ws.binaryType = 'arraybuffer'
    const probe = new PendingProbe(ws, this.wirePieces(ws, url), owner, (ended) => {
      if (this.probed === ended) this.probed = null
    })
    if (!(await probe.proven())) return null
    this.probed = probe
    // Use the latest ping interval in case it changed while the probe waited for its PONG.
    probe.setPingInterval(this.pingInterval)
    return probe
  }

  adoptProbe(): void {
    const probed = this.probed
    assert(probed !== null)
    this.probed = null
    const { ws, pieces } = probed.handOver()
    this.setupHandlers(ws, pieces)
  }

  start(): void {
    if (this.socket.tag !== 'idle') return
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
    const socket: Connecting = { tag: 'connecting', ws, pieces: this.wirePieces(ws, url), startedAt: performance.now() }
    this.socket = socket
    ws.onopen = () => this.adopt(socket)
    onUnopenedEnd(ws, () => this.connectFailed(socket))
  }

  private adopt(socket: Connecting): void {
    if (this.socket !== socket) return
    this.setupHandlers(socket.ws, socket.pieces)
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
  private letGo({ ws, pieces }: { ws: WebSocket; pieces: WirePieces }): void {
    ws.onopen = () => ws.close()
    ws.onmessage = ws.onclose = ws.onerror = null
    pieces.headroom.close()
    if (pieces.uploads instanceof UploadChain) pieces.uploads.abort()
    try {
      ws.close()
    } catch {}
  }

  attachHeartbeat(heartbeat: Heartbeat): void {
    this.heartbeat = heartbeat
    this.firstPing = 'waiting'
    // What the server announced comes at the rate it arrives at; a PONG, behind what the page announced.
    heartbeat.expectFrom(() =>
      Math.max(this.pieces?.receiver.expectedBy(heartbeat.pongTimeoutMs) ?? 0, this.pieces?.sender.acknowledgedBy ?? 0),
    )
  }

  detachHeartbeat(): void {
    this.heartbeat?.stop()
    this.heartbeat = null
    if (this.firstPing && this.firstPing !== 'waiting') clearTimeout(this.firstPing.timer)
    this.firstPing = null
  }

  drained(): Promise<void> {
    // A socket sends what it buffered before its close, but not what waits in its piece sender for headroom.
    if (this.socket.tag !== 'open' || !this.socket.pieces.sender.waitingBytes) return Promise.resolve()
    return new Promise((resolve) => this.drainCallbacks.push(resolve))
  }

  private settleDrained(): void {
    for (const cb of this.drainCallbacks.splice(0)) cb()
  }

  /** Every frame `ws` carries goes through its headroom's sender, which counts the bytes its receiver acknowledges. */
  private wirePieces(ws: WebSocket, wsUrl: string): WirePieces {
    const uplink = new Uplink()
    const downlink = new Downlink(uplink)
    const headroom = new ClientHeadroom({
      socket: {
        // A closing socket would discard the message with a console error: the replay resends what the page sent.
        send: (message) => {
          const { uploads } = pieces
          if (uploads instanceof UploadChain && uploads.switched) uploads.send(message)
          else if (ws.readyState <= WebSocket.OPEN) ws.send(message)
        },
        get bufferedAmount() {
          const { uploads } = pieces
          return ws.bufferedAmount + (uploads instanceof UploadChain ? uploads.liveQueuedBytes : 0)
        },
      },
      pingInterval: this.pingInterval,
      uplink,
      downlink,
      owner: this,
    })
    const pieces: WirePieces = {
      wsUrl,
      uploads: 'none',
      uplink,
      downlink,
      headroom,
      sender: headroom.sender,
      receiver: new ClientPieceReceiver({ owner: headroom }),
      pair: pairPublishes(),
    }
    return pieces
  }

  private setupHandlers(ws: WebSocket, pieces: WirePieces): void {
    const { downlink, headroom, sender, receiver, pair } = pieces
    this.socket = { tag: 'open', ws, pieces }
    const take = (frame: DecodedFrame, byteLength: number, at: number): boolean => {
      if (frame.tag === TAG.PIECES_ACK_REQ) return true
      const confirmed = sender.confirmedBytes
      if (frame.tag === TAG.PIECES_ACK) {
        if (!headroom.acknowledged(frame)) return false
        this.headroomChanged(sender)
      } else if (frame.tag === TAG.PONG) {
        sender.heartbeat(frame.took, at)
        this.heartbeatOf(ws)?.resetPong()
        this.owner.onTransportPong(frame.ended)
      } else if (frame.tag === TAG.STREAM_REQUEST_OPEN_ACK && pieces.uploads instanceof UploadChain) {
        pieces.uploads.acknowledged(frame.uploadIndex)
      } else {
        const paired = pair(frame)
        if (paired) this.owner.onTransportFrame(paired, this, byteLength, ws === this.abandoned?.ws)
      }
      if (sender.confirmedBytes > confirmed) this.heartbeatOf(ws)?.noteConfirmed(at)
      return true
    }
    ws.onmessage = ({ data }: MessageEvent) => {
      const now = performance.now()
      const raw = new Uint8Array(data as ArrayBuffer)
      this.heartbeatOf(ws)?.noteReceived(raw.byteLength, now)
      downlink.delivered(raw.byteLength, now)
      headroom.received()
      if (!receiveMessage(receiver, raw, now, take)) ws.close()
      else if (receiver.heldTag === TAG.RECONCILED && ws !== this.abandoned?.ws)
        this.owner.onTransportReconciledPiece(this)
    }
    ws.onclose = ({ code, reason }: CloseEvent) => {
      headroom.close()
      if (this.socket.tag !== 'open' || this.socket.ws !== ws) return
      this.socket = IDLE_SOCKET
      if (pieces.uploads instanceof UploadChain) pieces.uploads.abort()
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

  /** `ClientHeadroomOwner`: the live wire's sender sends what waited. */
  onHeadroom(headroom: ClientHeadroom): void {
    if (this.socket.tag !== 'open' || this.socket.pieces.headroom !== headroom) return
    headroom.sendWaiting()
    this.headroomChanged(headroom.sender)
  }

  /** What waited in its sender may have gone. */
  private headroomChanged(sender: PieceSender): void {
    if (sender.waitingBytes === 0) this.settleDrained()
    this.owner.onTransportHeadroom(this)
  }

  hasWire(): boolean {
    return this.socket.tag === 'open'
  }

  isConnecting(): boolean {
    return this.socket.tag === 'connecting'
  }

  sendFrame({ kind, frame, receivedAt }: OutboundFrame): void {
    const socket = this.socket
    assert(socket.tag === 'open')
    const { receiver, sender, headroom } = socket.pieces
    if (kind === 'acknowledgement') {
      sender.carry(() => receiver.report(stampWindowHold(frame, receivedAt)))
    } else {
      headroom.send(receiver.report(stampWindowHold(frame, receivedAt)))
    }
    if (this.firstPing && this.firstPing !== 'waiting') this.flushFirstPing()
  }

  /** Its frames wait behind the wire's queues, and for headroom that acknowledgements free. */
  get behindAfter(): number {
    return LOSSY_CONFIRM_SLACK_MS + WIRE_QUEUE_DELAY_MS + (this.pieces?.uplink.roundTrips.pathRtt ?? 0)
  }

  headroom(): number {
    assert(this.pieces)
    return this.pieces.headroom.headroomPastSent()
  }

  private get pieces(): WirePieces | null {
    return this.socket.tag === 'idle' ? null : this.socket.pieces
  }

  get uplink(): Uplink {
    assert(this.pieces)
    return this.pieces.uplink
  }

  get downlink(): Downlink {
    assert(this.pieces)
    return this.pieces.downlink
  }

  /** What its socket holds unsent, and what its piece sender hasn't handed it. */
  bufferedAmount(): number {
    const socket = this.socket
    if (socket.tag === 'idle') return 0
    const buffered = socket.tag === 'open' ? socket.ws.bufferedAmount : 0
    const { sender, uploads } = socket.pieces
    if (uploads instanceof UploadChain && uploads.carries) {
      return (
        Math.max(buffered + uploads.liveQueuedBytes, sender.transmittedBytes - sender.confirmedBytes) +
        sender.unhandedBytes
      )
    }
    return buffered + sender.unhandedBytes
  }

  /** What waits behind the rest of a frame, which goes whole. */
  dropQueued(ix: number): void {
    this.pieces?.sender.dropWaiting((frame) => {
      const tag = frame[0]
      return tag !== undefined && isSequencedTag(tag) && readU16(frame, 1) === ix
    })
  }

  abandonActiveTransport(): void {
    const socket = this.socket
    if (socket.tag !== 'open') return
    const {
      ws,
      pieces: { headroom, uploads },
    } = socket
    this.socket = IDLE_SOCKET
    this.closeAbandonedTransport()
    if (uploads instanceof UploadChain) uploads.abort()
    const usedUploads = uploads instanceof UploadChain && uploads.switched
    this.abandoned = { ws, headroom, usedUploads }
    ws.onopen = ws.onerror = null
    if (usedUploads) {
      ws.onclose = ({ code, reason }) => {
        ws.onclose = null
        headroom.close()
        if (code !== WS_CLOSE_REFUSED) return
        const end = endOfWire(reason)
        if (end?.kind === 'session-ended' || end?.kind === 'frame-refused')
          this.owner.onTransportClosed(this, end, true)
      }
    } else {
      ws.onclose = () => headroom.close()
    }
    this.settleDrained()
  }

  closeAbandonedTransport(code?: number): void {
    if (!this.abandoned) return
    const { ws, headroom } = this.abandoned
    this.abandoned = null
    ws.onmessage = ws.onclose = null
    headroom.close()
    try {
      ws.close(code)
    } catch {}
  }

  applyReconciledSettings(ctrl: ReconciledPayload): void {
    assert(this.pieces) // a RECONCILED came on its wire
    this.pingInterval = ctrl.pingInterval
    this.pieces.sender.setPingInterval(this.pingInterval)
    this.probed?.setPingInterval(this.pingInterval)
    // RECONCILED confirms the server received the first frame.
    this.pieces.sender.answered(performance.now())
    if (ctrl.uploadChain !== undefined) this.startUploads(ctrl.uploadChain)
  }

  private startUploads({ id, home }: NonNullable<ReconciledPayload['uploadChain']>): void {
    const socket = this.socket
    const requests = this.uploadRequests
    if (socket.tag !== 'open' || socket.pieces.uploads !== 'none' || requests === null || this.uploadsRefused) return
    const { ws, pieces } = socket
    const url = pinnedUploadUrl(pieces.wsUrl, home)
    const chain = new UploadChain({
      id,
      requests: { ...requests, url: () => url },
      openTimeoutMs: pingDeadline(this.pingInterval, CHANNEL_TRANSPORT.WS),
      leaveSocket: () => {
        if (ws.readyState !== WebSocket.OPEN) return false
        try {
          ws.send(encode.fin())
          return true
        } catch {
          return false
        }
      },
      onEnded: (end) => this.uploadsEnded(ws, chain, end),
    })
    pieces.uploads = chain
  }

  private uploadsEnded(ws: WebSocket, chain: UploadChain, end: UploadChainEnd): void {
    const socket = this.socket
    if (socket.tag !== 'open' || socket.ws !== ws || socket.pieces.uploads !== chain) return
    if (end.kind !== 'wrong-wire-version' && end.sticky) this.uploadsRefused = true
    if (end.kind === 'probe-failed') {
      socket.pieces.uploads = 'declined'
      return
    }
    this.abandonActiveTransport()
    this.owner.onTransportClosed(this, { kind: end.kind === 'wire-lost' ? 'lost' : end.kind })
  }

  private abandonedPageLeft(): void {
    const abandoned = this.abandoned
    if (!abandoned?.usedUploads || abandoned.ws.readyState !== WebSocket.OPEN) return
    this.closeAbandonedTransport(WS_CLOSE_PAGE_LEFT)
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
    socket.pieces.sender.send(socket.pieces.receiver.report(frame), 0)
  }

  dispose(mode: 'leave' | 'switch' = 'leave'): void {
    globalThis.removeEventListener?.('pagehide', this.onPageHide)
    this.letGoConnecting()
    // A socket sends what it was handed before its close.
    this.probed?.discard()
    const socket = this.socket
    this.socket = IDLE_SOCKET
    if (socket.tag === 'open') {
      const { ws, pieces } = socket
      const { uploads } = pieces
      pieces.sender.flush()
      pieces.headroom.close()
      ws.onopen = ws.onmessage = ws.onerror = ws.onclose = null
      if (mode === 'leave' && uploads instanceof UploadChain && uploads.carries) {
        void closeAfterUploads(ws, uploads, pingDeadline(this.pingInterval, CHANNEL_TRANSPORT.WS))
      } else {
        if (uploads instanceof UploadChain) uploads.abort()
        try {
          ws.close(mode === 'leave' ? WS_CLOSE_PAGE_LEFT : undefined)
        } catch {}
      }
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

/** A probed WebSocket and its pieces, the probe's own till the transport adopts them: its first PONG proves the wire,
 *  and from then on, till it ends, what it receives goes to `owner`. */
class PendingProbe implements ProbeWire {
  private phase: 'proving' | 'reporting' | 'adopted' | 'ended' = 'proving'
  private readonly proof: Deferred<boolean>
  private readonly timer: ReturnType<typeof setTimeout>
  private readonly ws: WebSocket
  private readonly pieces: WirePieces
  private readonly owner: ProbeOwner
  /** Told once it ends, proven or not. */
  private readonly onEnded: (probe: PendingProbe) => void

  constructor(ws: WebSocket, pieces: WirePieces, owner: ProbeOwner, onEnded: (probe: PendingProbe) => void) {
    this.ws = ws
    this.pieces = pieces
    this.owner = owner
    this.onEnded = onEnded
    this.proof = createDeferred<boolean>()
    this.timer = setTimeout(() => this.proof.resolve(false), WS_PROBE_TIMEOUT_MS)
    ws.onmessage = ({ data }: MessageEvent) => {
      if (!receiveMessage(pieces.receiver, new Uint8Array(data as ArrayBuffer), performance.now(), this.take))
        ws.close()
    }
    onUnopenedEnd(ws, () => this.end())
    ws.onopen = () => {
      ws.onclose = () => {
        const wasReporting = this.phase === 'reporting'
        this.end()
        if (wasReporting) owner.onProbeClosed()
      }
      ws.onerror = () => {}
      pieces.sender.send(encode.ping(), 0)
    }
  }

  /** Whether its PONG came in time; from then on it reports to its owner. If not, it ended. */
  async proven(): Promise<boolean> {
    const alive = await this.proof.promise
    clearTimeout(this.timer)
    // Its socket may have closed between the PONG and this line.
    if (!alive || this.phase === 'ended') {
      this.end()
      return false
    }
    this.phase = 'reporting'
    return true
  }

  /** The transport takes its socket and pieces: the probe owns nothing from here on. */
  handOver(): { ws: WebSocket; pieces: WirePieces } {
    assert(this.phase === 'reporting')
    this.phase = 'adopted'
    return { ws: this.ws, pieces: this.pieces }
  }

  ping(): void {
    try {
      this.pieces.sender.send(withTook(encode.ping(), this.pieces.receiver.took), 0)
    } catch {}
  }

  send(frame: Uint8Array<ArrayBuffer>): void {
    try {
      this.pieces.sender.send(frame, 0)
    } catch {
      // Socket died between the open event and this send — `onProbeClosed` aborts the attempt.
    }
  }

  close(): void {
    if (this.phase !== 'adopted') this.end()
  }

  get uplink(): Uplink {
    return this.pieces.uplink
  }

  setPingInterval(pingInterval: number): void {
    this.pieces.sender.setPingInterval(pingInterval)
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
    this.pieces.sender.flush()
    this.pageLeft()
    this.end()
  }

  private readonly take = (frame: DecodedFrame, byteLength: number, at: number): boolean => {
    const { headroom, sender } = this.pieces
    if (frame.tag === TAG.PIECES_ACK) return headroom.acknowledged(frame)
    if (frame.tag === TAG.PIECES_ACK_REQ) return true
    if (frame.tag === TAG.PONG) {
      sender.heartbeat(frame.took, at)
      if (this.phase === 'reporting') this.owner.onProbePong()
      else this.proof.resolve(true)
    } else if (this.phase === 'reporting') {
      const paired = this.pieces.pair(frame)
      if (paired) this.owner.onProbeFrame(paired, byteLength)
    }
    return true
  }

  /** The one way it ends: its socket closed, its proof failed, or the upgrade or the transport let it go. */
  private end(): void {
    if (this.phase === 'ended') return
    this.phase = 'ended'
    this.ws.onopen = this.ws.onmessage = this.ws.onerror = this.ws.onclose = null
    clearTimeout(this.timer)
    this.proof.resolve(false)
    this.pieces.headroom.close()
    this.onEnded(this)
    try {
      this.ws.close()
    } catch {}
  }
}

/** Hands `take` the frames of a WebSocket message that arrived at `at`; false where its wire closes. */
function receiveMessage(
  receiver: ClientPieceReceiver,
  raw: Uint8Array<ArrayBuffer>,
  at: number,
  take: (frame: DecodedFrame, byteLength: number, at: number) => boolean,
): boolean {
  // Frames bundled into one message share its arrival time.
  const riding: { frame: DecodedFrame; bytes: number }[] = []
  let last: DecodedFrame | null = null
  let lastBytes = 0
  try {
    const frames = isOneFrame(raw) ? [raw] : Array.from(messageFrames(raw))
    const own = frames.pop()!
    for (const each of frames) {
      const frame = decode(each)
      receiver.arrived(frame.tag, each.byteLength, at, 'riding')
      riding.push({ frame, bytes: each.byteLength })
    }
    const frame = decode(own)
    if (frame.tag === TAG.ANNOUNCE) receiver.announce(frame.bytes, at, frame.floor)
    else if (frame.tag === TAG.PIECE) {
      const whole = receiver.add(frame.total, frame.piece, at)
      if (whole !== null) {
        last = decode(whole)
        lastBytes = whole.byteLength
      }
    } else {
      receiver.arrived(frame.tag, own.byteLength, at, 'alone')
      last = frame
      lastBytes = own.byteLength
    }
  } catch {
    return false
  }
  for (const { frame, bytes } of riding) if (!take(frame, bytes, at)) return false
  return last === null || take(last, lastBytes, at)
}
