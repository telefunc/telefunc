export { Upgrade }
export type { ProbeOwner, ProbeWire, UpgradeOwner, UpgradeSource, UpgradeTarget }

import type { ReceivedFrame } from './pairPublishes.js'
import type { ClientChannelTransport } from './ClientConnection.js'
import { UPGRADE_ATTEMPT_TIMEOUT_MS, UPGRADE_HANDOFF_JOIN_TIMEOUT_MS, CHANNEL_TRANSPORT } from '../../constants.js'
import { encode } from '../../wire/frame.js'
import { TAG } from '../../wire/tags.js'
import { pingDeadline } from '../../wire/pingDeadline.js'
import { assert } from '../../../utils/assert.js'
import { createDeferred } from '../../../utils/createDeferred.js'
import { Heartbeat } from './Heartbeat.js'

/** The probe wire `WsTransport.probe` returns. Until the seal, `Upgrade` keeps it alive with a heartbeat of its own. */
type ProbeWire = {
  ping: () => void
  /** Sends on the probe, which isn't the connection's transport yet. */
  send: (frame: Uint8Array<ArrayBuffer>) => void
}

/** What the open probe tells the upgrade until it closes or is adopted. */
interface ProbeOwner {
  onProbePong(): void
  onProbeFrame(frame: ReceivedFrame): void
  onProbeClosed(): void
}

/** The wire an upgrade moves FROM: it has to carry the barrier as its last frame. */
type UpgradeSource = ClientChannelTransport & {
  /** Ends the wire's uplink with `last`, behind everything it holds; it sends nothing after. */
  seal(last: Uint8Array<ArrayBuffer>): void
  /** When the wire last delivered part of a frame and not its end. */
  readonly frameCrossingAt: number
}

/** The wire an upgrade moves TO: it has to be openable without becoming the transport, and adoptable at the seal. */
type UpgradeTarget = ClientChannelTransport & {
  /** Opens a probe, or none once `signal` aborts: one still opening closes. */
  probe(owner: ProbeOwner, signal: AbortSignal): Promise<ProbeWire | null>
  /** The probe becomes the transport. Till the server's COMMITTED, it sends `earlyBytes` of what the server holds for
   *  the commit, and holds the rest. */
  adoptProbe(earlyBytes: number): void
}

/** The connection an upgrade moves from its SSE wire to a WebSocket. */
interface UpgradeOwner {
  /** The page sealed its SSE wire's uplink: `to` is the transport from here. */
  swap(to: UpgradeTarget): void
  /** The SSE wire's FIN came, its last frame: what the WebSocket delivered meanwhile goes, in order. */
  switched(held: ReceivedFrame[]): void
  /** The switch failed after the seal: the connection lost both wires. */
  lost(): void
}

type UpgradeOptions = {
  owner: UpgradeOwner
}

type UpgradeState =
  | { tag: 'idle'; allowed: boolean }
  | {
      tag: 'probing'
      abort: AbortController
      /** The early bytes of the READY, or null where the attempt ended first. */
      settleReady: (earlyBytes: number | null) => void
      /** Keeps the probe alive once it opened. */
      heartbeat: Heartbeat | null
    }
  | {
      tag: 'switching'
      from: UpgradeSource
      to: UpgradeTarget
      /** What `to` delivered, held till `from`'s FIN. */
      held: ReceivedFrame[]
      /** When `from` last delivered a frame. */
      fromAt: number
      quietTimer: ReturnType<typeof setTimeout>
    }

/** The SSE→WS upgrade. It probes: a WebSocket opens beside the SSE wire, and PREPARE/READY stage it at the server for
 *  the session. It seals: the SSE wire's uplink ends with the BARRIER, and the WebSocket is the transport from then on.
 *  It switches: the SSE wire's frames go to their channels as they come, the WebSocket's wait for its FIN. */
class Upgrade implements ProbeOwner {
  private readonly owner: UpgradeOwner
  /** Only while the connection is open: it goes with the open state it was in (see `stop`). */
  private state: UpgradeState = { tag: 'idle', allowed: true }

  constructor({ owner }: UpgradeOptions) {
    this.owner = owner
  }

  /** No attempt is in flight, and none gave the upgrade up for good. */
  get canStart(): boolean {
    return this.state.tag === 'idle' && this.state.allowed
  }

  /** From the seal to the old wire's FIN. */
  get switching(): boolean {
    return this.state.tag === 'switching'
  }

  /** Runs one attempt from `from` to `to`, `attempt` the number of its probe: it ends probing, or switching. */
  async start(
    from: UpgradeSource,
    to: UpgradeTarget,
    { sessionId, attempt, pingInterval }: { sessionId: string; attempt: number; pingInterval: number },
  ): Promise<void> {
    assert(this.canStart)
    const abort = new AbortController()
    const ready = createDeferred<number | null>()
    this.state = { tag: 'probing', abort, settleReady: ready.resolve, heartbeat: null }
    abort.signal.addEventListener('abort', () => ready.resolve(null), { once: true })
    let earlyBytes: number | null = null
    try {
      earlyBytes = await this.prepare(to, abort, ready.promise, { sessionId, attempt, pingInterval })
    } finally {
      // The attempt's one exit short of the seal: its probe goes with `to`, and the old wire was never touched.
      if (earlyBytes === null) {
        abort.abort()
        to.dispose()
        if (this.probes(abort)) this.state = { tag: 'idle', allowed: true }
      }
    }
    if (earlyBytes !== null) this.seal(from, to, attempt, earlyBytes)
  }

  /** Opens `to`'s probe, keeps it alive with bare PINGs, and exchanges PREPARE/READY on it: the early bytes its READY
   *  grants, or null where the attempt ended first. */
  private async prepare(
    to: UpgradeTarget,
    abort: AbortController,
    ready: Promise<number | null>,
    { sessionId, attempt, pingInterval }: { sessionId: string; attempt: number; pingInterval: number },
  ): Promise<number | null> {
    const probe = await to.probe(this, abort.signal)
    if (probe === null || !this.probes(abort)) return null
    assert(this.state.tag === 'probing')
    const heartbeat = new Heartbeat({
      intervalMs: pingInterval,
      // The probe is a WebSocket.
      pongTimeoutMs: pingDeadline(pingInterval, CHANNEL_TRANSPORT.WS),
      send: () => probe.ping(),
      onDead: () => abort.abort(),
    })
    this.state.heartbeat = heartbeat
    heartbeat.start(false)
    const deadline = setTimeout(() => abort.abort(), UPGRADE_ATTEMPT_TIMEOUT_MS)
    probe.send(encode.prepare({ sessionId, attempt }))
    const earlyBytes = await ready
    clearTimeout(deadline)
    heartbeat.stop()
    return this.probes(abort) ? earlyBytes : null
  }

  /** The attempt under `abort` is the one probing. */
  private probes(abort: AbortController): boolean {
    return this.state.tag === 'probing' && this.state.abort === abort
  }

  /** In one step: the old wire's uplink ends with the BARRIER, and the probe is the transport. */
  private seal(from: UpgradeSource, to: UpgradeTarget, attempt: number, earlyBytes: number): void {
    from.seal(encode.barrier(attempt))
    to.adoptProbe(earlyBytes)
    this.state = {
      tag: 'switching',
      from,
      to,
      held: [],
      fromAt: performance.now(),
      quietTimer: setTimeout(() => this.onQuiet(), UPGRADE_HANDOFF_JOIN_TIMEOUT_MS),
    }
    this.owner.swap(to)
  }

  /** Whether the switch takes a frame `source` delivered: one of the new wire's, held till the old wire's FIN, and that
   *  FIN, which ends the switch. The old wire's other frames go to their channels as they come: the server wrote them
   *  all before any of the new wire's. */
  takes(frame: ReceivedFrame, source: ClientChannelTransport): boolean {
    const u = this.state
    if (u.tag !== 'switching') return false
    if (source === u.to) {
      u.held.push(frame)
      return true
    }
    if (source !== u.from) return false
    u.fromAt = performance.now()
    if (frame.tag !== TAG.FIN) return false
    this.endSwitch(u)
    this.owner.switched(u.held)
    return true
  }

  /** A wire closed: the old one, before its FIN, loses the switch. */
  onTransportClosed(transport: ClientChannelTransport): void {
    const u = this.state
    if (u.tag === 'switching' && transport === u.from) this.owner.lost()
  }

  /** The connection left its open state, or lost its wire: the attempt ends, or the switch, the old wire with it, and
   *  what the new wire delivered goes unread. */
  stop(): void {
    const u = this.state
    if (u.tag === 'probing') {
      u.abort.abort()
      this.state = { tag: 'idle', allowed: true }
    } else if (u.tag === 'switching') this.endSwitch(u)
  }

  /** As `stop`, and no attempt starts again. */
  disable(): void {
    this.stop()
    this.state = { tag: 'idle', allowed: false }
  }

  private endSwitch(u: Extract<UpgradeState, { tag: 'switching' }>): void {
    clearTimeout(u.quietTimer)
    this.state = { tag: 'idle', allowed: true }
    u.from.detachHeartbeat()
    u.from.abandonActiveTransport()
    u.from.dispose()
  }

  onProbePong(): void {
    const u = this.state
    if (u.tag === 'probing') u.heartbeat?.resetPong()
  }

  onProbeFrame(frame: ReceivedFrame): void {
    const u = this.state
    if (u.tag === 'probing' && frame.tag === TAG.READY && frame.payload !== null)
      u.settleReady(frame.payload.earlyBytes)
  }

  onProbeClosed(): void {
    const u = this.state
    if (u.tag === 'probing') u.abort.abort()
  }

  private onQuiet(): void {
    const u = this.state
    assert(u.tag === 'switching')
    // Wait for a full quiet interval on the old wire before giving up on its FIN.
    const quiet = performance.now() - Math.max(u.fromAt, u.from.frameCrossingAt)
    if (quiet < UPGRADE_HANDOFF_JOIN_TIMEOUT_MS) {
      u.quietTimer = setTimeout(() => this.onQuiet(), UPGRADE_HANDOFF_JOIN_TIMEOUT_MS - quiet)
      return
    }
    this.owner.lost()
  }
}
