export { Upgrade }
export type {
  AttemptEnd,
  BarrierEmission,
  JoinRelease,
  ProbeOwner,
  ProbeSession,
  ProbeWire,
  UpgradeOwner,
  UpgradeSource,
  UpgradeTarget,
}

import type { ReceivedFrame } from './pairPublishes.js'
import type { ClientChannelTransport, OutboundFrame } from './ClientConnection.js'
import type { ReadyPayload, ReconciledPayload } from '../../wire/payloads.js'
import {
  UPGRADE_ATTEMPT_TIMEOUT_MS,
  UPGRADE_HANDOFF_BUFFER_BYTES,
  UPGRADE_HANDOFF_BUFFER_FRAMES,
  UPGRADE_HANDOFF_JOIN_TIMEOUT_MS,
  CHANNEL_TRANSPORT,
} from '../../constants.js'
import { encode } from '../../wire/frame.js'
import { TAG } from '../../wire/tags.js'
import { pingDeadline } from '../../wire/pingDeadline.js'
import { assert } from '../../../utils/assert.js'
import { assertProtocol } from '../../wire/protocolViolation.js'
import { createDeferred } from '../../../utils/createDeferred.js'
import { randomUuid } from '../../../utils/randomUuid.js'
import { Heartbeat } from './Heartbeat.js'

/** The probe wire `WsTransport.probe` returns. Until the swap commits, its caller keeps it alive: `Upgrade` does so
 *  with a Heartbeat of its own. */
type ProbeWire = {
  ping: () => void
  /** Exchanges PREPARE/READY without the probe becoming the transport — adopting it early would put a sessionless
   *  wire in the connection's `transport`. */
  send: (frame: Uint8Array<ArrayBuffer>) => void
  /** Closes it; it tells its owner nothing more. */
  close: () => void
}

/** What the open probe tells the upgrade until it closes or is adopted. */
interface ProbeOwner {
  onProbePong(): void
  onProbeFrame(frame: ReceivedFrame, byteLength: number): void
  onProbeClosed(): void
}

type ProbeSession = {
  upgradeId: string
  sessionId: string
  probeHeartbeat: Heartbeat
}

/** Kept apart, as recovery differs: `emitted` may have reached the server, `not-emitted` leaves the wire usable. */
type BarrierEmission = 'emitted' | 'not-emitted'

/** What an attempt asks of the connection between its steps. */
type AttemptHooks = {
  /** Settles once the RECONCILE in flight has its RECONCILED, which may name a channel the barrier lists. */
  reconcileSettled: (signal: AbortSignal) => Promise<void>
  /** Runs once the old wire stops taking sends to emit the barrier. */
  beforeBarrier: () => void
  /** The barrier's frame, built as the old wire sends it. */
  barrier: (session: ProbeSession) => OutboundFrame
  /** `to` becomes the connection's transport. */
  adopt: (to: UpgradeTarget) => void
}

/** How an attempt ended: `'aborted'` before its barrier, its probe gone or never opened; `'not-ready'` without a
 *  matching READY; `'not-emitted'` with its barrier never sent, so the old wire stays usable; `'stranded'` aborted
 *  after its barrier went; `'flipped'` onto the new wire, with the completion frames the probe delivered before, in
 *  order, for the connection to apply before it calls `tryComplete`. */
type AttemptEnd =
  | { tag: 'aborted' | 'not-ready' | 'not-emitted' | 'stranded' }
  | { tag: 'flipped'; completion: ReceivedFrame[] }

/** The wire an upgrade moves FROM: it has to carry the barrier as its last frame. */
type UpgradeSource = ClientChannelTransport & {
  emitBarrier(buildFrame: () => OutboundFrame, signal: AbortSignal): Promise<BarrierEmission>
  /** When the wire last delivered part of a frame and not its end. */
  readonly frameCrossingAt: number
}

/** The wire an upgrade moves TO: it has to be openable without becoming the transport, and
 *  adoptable once the barrier commits. */
type UpgradeTarget = ClientChannelTransport & {
  /** Opens a probe, or none once `signal` aborts: one still opening closes. */
  probe(owner: ProbeOwner, signal: AbortSignal): Promise<ProbeWire | null>
  adoptProbe(): void
}

type PreparedAttempt = {
  attempt: AbortController
  to: UpgradeTarget
  deadline: ReturnType<typeof setTimeout>
  session: ProbeSession
}

type ReadyUpgrade = PreparedAttempt & { tag: 'ready' }

type Handoff = {
  from: UpgradeSource
  finReceived: boolean
  committed: boolean
  bufferedBytes: number
  bufferedFrames: number
  deferredOmitted: number[]
}

type JoiningUpgrade = Handoff & {
  tag: 'joining'
  upgradeId: string
  buffer: { old: ReceivedFrame[]; new: ReceivedFrame[] }
  joinTimer: ReturnType<typeof setTimeout>
  oldDeliveredAt: number
}

type UpgradeState =
  | { tag: 'idle'; allowed: boolean }
  | { tag: 'probing'; attempt: AbortController; to: UpgradeTarget }
  | (PreparedAttempt & { tag: 'preparing'; settleReady: (payload: ReadyPayload | null) => void })
  | ReadyUpgrade
  | (PreparedAttempt & Handoff & { tag: 'pre-flip'; held: ReceivedFrame[] })
  | JoiningUpgrade

/** The upgrade hands the connection off, before its flip or after. */
function inHandoff(u: UpgradeState): u is Extract<UpgradeState, { tag: 'pre-flip' | 'joining' }> {
  return u.tag === 'pre-flip' || u.tag === 'joining'
}

/** FIN (old wire) and RECONCILED (new wire) complete the join; everything else is payload. */
function isUpgradeCompletionFrame(frame: ReceivedFrame): boolean {
  return frame.tag === TAG.FIN || frame.tag === TAG.RECONCILED
}

/** What a frame a wire delivers is to the connection: `'dispatch'` it outside a flipped handoff; inside one, `'held'`
 *  for the join, `'complete'` to apply as one of the join's completion frames, or `'fallback'` once the handoff's buffer
 *  went past its budget. */
type HandoffFrame = 'dispatch' | 'held' | 'complete' | 'fallback'

/** What a join releases, in the order the server wrote it: the old wire's frames, then the new wire's. The channels its
 *  RECONCILED left out close unacknowledged between them. */
type JoinRelease = { old: ReceivedFrame[]; deferredOmitted: number[]; new: ReceivedFrame[] }

/** The connection an upgrade moves from its SSE wire to a WebSocket. */
interface UpgradeOwner {
  /** The join didn't complete in time: the connection goes back to SSE. */
  onHandoffFailed(): void
}

type UpgradeOptions = {
  owner: UpgradeOwner
}

/** The SSE→WS upgrade: a WebSocket probe staged beside the SSE wire, the barrier that ends the old wire, and the join
 *  of both wires' frames once the connection flipped to the new one. The connection runs an attempt with `run`. */
class Upgrade implements ProbeOwner {
  private readonly owner: UpgradeOwner
  /** Only while the connection is open: it goes with the open state it was in (see `forget`). */
  private state: UpgradeState = { tag: 'idle', allowed: true }

  constructor({ owner }: UpgradeOptions) {
    this.owner = owner
  }

  get flipped(): boolean {
    return this.state.tag === 'joining'
  }

  /** Hold sends from the barrier until its RECONCILED arrives. */
  get gatesSends(): boolean {
    const u = this.state
    return inHandoff(u) && !u.committed
  }

  get ready(): boolean {
    return this.state.tag === 'ready'
  }

  /** From READY until the join ends, only the upgrade may send a RECONCILE. */
  get holdsReconcile(): boolean {
    return this.ready || this.handingOff
  }

  get handingOff(): boolean {
    return inHandoff(this.state)
  }

  /** Close channels omitted by the handoff's RECONCILED when the join ends. */
  deferOmitted(ixes: number[]): void {
    const u = this.state
    if (!inHandoff(u)) return
    for (const ix of ixes) u.deferredOmitted.push(ix)
  }

  isLeftWire(transport: ClientChannelTransport): boolean {
    const u = this.state
    return u.tag === 'joining' && transport === u.from
  }

  takeHandoffFrame(frame: ReceivedFrame, source: ClientChannelTransport, byteLength: number): HandoffFrame {
    const u = this.state
    if (u.tag !== 'joining') return 'dispatch'
    if (isUpgradeCompletionFrame(frame)) return 'complete'
    if (source === u.from) {
      u.oldDeliveredAt = performance.now()
      u.buffer.old.push(frame)
    } else {
      u.buffer.new.push(frame)
    }
    // Keep the frame that exceeds the budget in case fallback needs to deliver it.
    return this.countBufferedFrame(u, byteLength) ? 'held' : 'fallback'
  }

  /** No attempt is in flight, and none gave the upgrade up for good. */
  get canStart(): boolean {
    return this.state.tag === 'idle' && this.state.allowed
  }

  /** Whether a RECONCILED applies: in a handoff, only the one of its upgrade. */
  onReconciled(ctrl: ReconciledPayload): boolean {
    const u = this.state
    if (!inHandoff(u)) return true
    // The old wire's, to a RECONCILE settled before the barrier that a batch POST carried again (`SseTransport.hold`).
    if (ctrl.upgradeId === undefined) return false
    const upgradeId = u.tag === 'pre-flip' ? u.session.upgradeId : u.upgradeId
    assertProtocol(ctrl.upgradeId === upgradeId, 'RECONCILED of another upgrade')
    assertProtocol(!u.committed, 'a second RECONCILED of the upgrade')
    u.committed = true
    return true
  }

  abortAttempt(): void {
    const u = this.state
    if (u.tag !== 'idle' && u.tag !== 'joining') u.attempt.abort()
  }

  /** The page left for good: the probe says so. A joining probe is the connection's transport already. */
  pageLeft(): void {
    const u = this.state
    if (u.tag !== 'idle' && u.tag !== 'joining') u.to.pageLeft()
  }

  /** The connection left its open state: ends the attempt or the join, and returns the join it ended. */
  forget(): JoiningUpgrade | null {
    const u = this.state
    if (u.tag === 'idle') return null
    if (u.tag === 'joining') {
      this.endJoin(u)
      return u
    }
    u.attempt.abort()
    this.endAttempt(u.attempt)
    return null
  }

  /** Disable future upgrades and return any undelivered frames from the old wire. */
  abandon(): Omit<JoinRelease, 'new'> | null {
    const abandoned = this.forget()
    this.state = { tag: 'idle', allowed: false }
    if (abandoned === null) return null
    return { old: abandoned.buffer.old, deferredOmitted: abandoned.deferredOmitted }
  }

  /** Counts a frame into the handoff's buffer; false once the buffer is past its budget. */
  private countBufferedFrame(u: Handoff, byteLength: number): boolean {
    u.bufferedFrames += 1
    u.bufferedBytes += byteLength
    return u.bufferedFrames <= UPGRADE_HANDOFF_BUFFER_FRAMES && u.bufferedBytes <= UPGRADE_HANDOFF_BUFFER_BYTES
  }

  onProbePong(): void {
    const u = this.state
    if (u.tag === 'preparing' || u.tag === 'ready' || u.tag === 'pre-flip') u.session.probeHeartbeat.resetPong()
  }

  onProbeFrame(frame: ReceivedFrame, byteLength: number): void {
    const u = this.state
    if (frame.tag === TAG.READY) {
      if (u.tag === 'preparing') u.settleReady(frame.payload)
      return
    }
    if (u.tag !== 'pre-flip') return
    // Apply completion frames only after the probe becomes the active transport.
    u.held.push(frame)
    if (!this.countBufferedFrame(u, byteLength)) u.attempt.abort()
  }

  onProbeClosed(): void {
    this.abortAttempt()
  }

  handleFin(): JoinRelease | null {
    const u = this.state
    if (!inHandoff(u)) return null
    u.finReceived = true
    return this.tryComplete()
  }

  tryComplete(): JoinRelease | null {
    const u = this.state
    if (u.tag !== 'joining' || !u.finReceived || !u.committed) return null
    this.endJoin(u)
    return { old: u.buffer.old, deferredOmitted: u.deferredOmitted, new: u.buffer.new }
  }

  private endAttempt(attempt: AbortController): void {
    const u = this.state
    if (u.tag === 'idle' || u.tag === 'joining' || u.attempt !== attempt) return
    if (u.tag !== 'probing') clearTimeout(u.deadline)
    this.state = { tag: 'idle', allowed: true }
  }

  private endJoin(u: JoiningUpgrade): void {
    clearTimeout(u.joinTimer)
    this.state = { tag: 'idle', allowed: true }
    retireOldWire(u.from)
  }

  /** Runs one attempt from `from` to `to`, its steps in order: the probe staged, the RECONCILE in flight settled, the
   *  barrier emitted, then the flip. A `to` it didn't hand to `adopt` it disposes. */
  async run(
    from: UpgradeSource,
    to: UpgradeTarget,
    { sessionId, pingInterval, attempt: probeAttempt }: { sessionId: string; pingInterval: number; attempt: number },
    hooks: AttemptHooks,
  ): Promise<AttemptEnd> {
    assert(this.state.tag === 'idle')
    const attempt = new AbortController()
    this.state = { tag: 'probing', attempt, to }
    let adopted = false
    try {
      const ready = await this.stage(to, { sessionId, attempt: probeAttempt }, pingInterval, attempt)
      if (ready === 'no-probe') return { tag: 'aborted' }
      if (ready === 'not-ready') return { tag: 'not-ready' }
      await hooks.reconcileSettled(attempt.signal)
      if (attempt.signal.aborted) return { tag: 'aborted' }
      this.state = {
        ...ready,
        tag: 'pre-flip',
        from,
        finReceived: false,
        committed: false,
        held: [],
        bufferedBytes: 0,
        bufferedFrames: 0,
        deferredOmitted: [],
      }
      hooks.beforeBarrier()
      const emission = await from.emitBarrier(() => hooks.barrier(ready.session), attempt.signal)
      if (emission === 'not-emitted') return { tag: 'not-emitted' }
      if (attempt.signal.aborted) return { tag: 'stranded' }
      hooks.adopt(to)
      adopted = true
      return { tag: 'flipped', completion: this.flip() }
    } finally {
      // A target it didn't adopt goes with it: its probe closes with the attempt, and the transport is disposed.
      if (!adopted) {
        attempt.abort()
        to.dispose()
      }
      this.endAttempt(attempt)
    }
  }

  /** Opens `to`'s probe and exchanges PREPARE/READY on it: the session its barrier commits, or why not.
   *  `'no-probe'`: no probe opened, or the attempt aborted meanwhile; `'not-ready'`: no matching READY came, and the
   *  attempt is aborted. */
  private async stage(
    to: UpgradeTarget,
    { sessionId, attempt: probeAttempt }: { sessionId: string; attempt: number },
    pingInterval: number,
    attempt: AbortController,
  ): Promise<ReadyUpgrade | 'no-probe' | 'not-ready'> {
    const probe = await to.probe(this, attempt.signal)
    if (attempt.signal.aborted || !probe) {
      probe?.close()
      return 'no-probe'
    }
    assert(this.state.tag === 'probing' && this.state.attempt === attempt)
    const probeHeartbeat = this.keepProbeAlive(probe, attempt, pingInterval)
    const upgradeId = randomUuid()
    const session = { upgradeId, sessionId, probeHeartbeat }
    const ready = createDeferred<ReadyPayload | null>()
    const onAbort = () => ready.resolve(null)
    attempt.signal.addEventListener('abort', onAbort, { once: true })
    const deadline = setTimeout(() => attempt.abort(), UPGRADE_ATTEMPT_TIMEOUT_MS)
    this.state = { tag: 'preparing', attempt, to, deadline, session, settleReady: ready.resolve }
    try {
      probe.send(encode.prepare({ upgradeId, sessionId, attempt: probeAttempt }))
      const answer = await ready.promise
      if (!answer || attempt.signal.aborted) {
        attempt.abort()
        return 'not-ready'
      }
      assertProtocol(answer.upgradeId === upgradeId, 'READY of another upgrade')
    } finally {
      attempt.signal.removeEventListener('abort', onAbort)
    }
    const prepared: ReadyUpgrade = { tag: 'ready', attempt, to, deadline, session }
    this.state = prepared
    return prepared
  }

  /** The probe is nobody's transport yet, so it has no heartbeat of its own: this one keeps it
   *  alive until the flip adopts it, and any death — its own or the attempt's — closes both. */
  private keepProbeAlive(probe: ProbeWire, attempt: AbortController, intervalMs: number): Heartbeat {
    const heartbeat = new Heartbeat({
      intervalMs,
      // The probe is a WebSocket.
      pongTimeoutMs: pingDeadline(intervalMs, CHANNEL_TRANSPORT.WS),
      send: () => probe.ping(),
      onDead: () => attempt.abort(),
    })
    heartbeat.start(false)
    attempt.signal.addEventListener(
      'abort',
      () => {
        heartbeat.stop()
        probe.close()
      },
      { once: true },
    )
    return heartbeat
  }

  /** Adopt the probe and buffer its payload frames before handing off any completion frames. */
  private flip(): ReceivedFrame[] {
    const u = this.state
    assert(u.tag === 'pre-flip')
    const { tag, attempt, to, deadline, session, held, ...handoff } = u
    clearTimeout(deadline)
    session.probeHeartbeat.stop()
    const buffer: JoiningUpgrade['buffer'] = { old: [], new: [] }
    const completion: ReceivedFrame[] = []
    for (const frame of held) {
      if (isUpgradeCompletionFrame(frame)) completion.push(frame)
      else buffer.new.push(frame)
    }
    this.state = {
      ...handoff,
      tag: 'joining',
      upgradeId: session.upgradeId,
      buffer,
      oldDeliveredAt: performance.now(),
      joinTimer: setTimeout(() => this.onJoinTimeout(), UPGRADE_HANDOFF_JOIN_TIMEOUT_MS),
    }
    to.adoptProbe()
    return completion
  }

  private onJoinTimeout(): void {
    const u = this.state
    assert(u.tag === 'joining')
    // Wait for a full quiet interval on the old wire, excluding PONGs, before giving up on its FIN.
    const quiet = u.finReceived ? Infinity : performance.now() - Math.max(u.oldDeliveredAt, u.from.frameCrossingAt)
    if (quiet < UPGRADE_HANDOFF_JOIN_TIMEOUT_MS) {
      u.joinTimer = setTimeout(() => this.onJoinTimeout(), UPGRADE_HANDOFF_JOIN_TIMEOUT_MS - quiet)
      return
    }
    this.owner.onHandoffFailed()
  }
}

function retireOldWire(transport: ClientChannelTransport): void {
  transport.detachHeartbeat()
  transport.dispose()
}
