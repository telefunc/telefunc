export { Upgrade }
export type { ProbeOwner, ProbeWire, UpgradeOwner, UpgradeSource, UpgradeTarget }

import type { ReceivedFrame } from './pairPublishes.js'
import type { ClientChannelTransport } from './ClientConnection.js'
import {
  CHANNEL_TRANSPORT,
  UPGRADE_PATIENCE_MAX_MS,
  UPGRADE_PATIENCE_MIN_MS,
  UPGRADE_RETRY_MAX_MS,
} from '../../constants.js'
import { encode } from '../../wire/frame.js'
import type { ReadyPayload } from '../../wire/payloads.js'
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
  /** When the wire's uplink last moved bytes, or now while what it sent is out or waits to go again, each within a
   *  deadline of its own. Till the COMMITTED, the switch waits on it alone: the barrier may be lost on it, whatever
   *  the downlink delivers. */
  readonly uplinkActiveAt: number
  /** When the wire's downlink last delivered bytes. From the COMMITTED, the switch waits on it alone: the FIN comes
   *  behind them, and a WebSocket alive beside it says nothing of whether the FIN can still come. */
  readonly downlinkActiveAt: number
}

/** The wire an upgrade moves TO: it has to be openable without becoming the transport, and adoptable at the seal. */
type UpgradeTarget = ClientChannelTransport & {
  /** Opens a probe that sends by the session's `pingInterval`, or none once `signal` aborts: one still opening closes. */
  probe(owner: ProbeOwner, signal: AbortSignal, pingInterval: number): Promise<ProbeWire | null>
  /** The probe becomes the transport. Till the server's COMMITTED, it sends the READY's
   *  `earlyBytes` of what the server holds for the commit, and holds the rest. */
  adoptProbe(ready: ReadyPayload): void
}

/** The connection an upgrade moves from its SSE wire to a WebSocket. */
interface UpgradeOwner {
  /** The page sealed its SSE wire's uplink: `to` is the transport from here. */
  swap(to: UpgradeTarget): void
  /** The SSE wire's FIN came, its last frame: what the WebSocket delivered meanwhile goes, in order. */
  switched(held: ReceivedFrame[]): void
  /** The switch failed after the seal: the connection lost both wires. */
  lost(): void
  /** The wait after a failed attempt is out: another may start. */
  maybeUpgrade(): void
}

type UpgradeOptions = {
  owner: UpgradeOwner
}

type AttemptOptions = { sessionId: string; attempt: number; pingInterval: number; oldRound: number }

type UpgradeState =
  | { tag: 'idle' }
  | {
      tag: 'probing'
      abort: AbortController
      /** The READY, or null where the attempt ended first. */
      settleReady: (ready: ReadyPayload | null) => void
      /** Keeps the probe alive once it opened. */
      heartbeat: Heartbeat | null
    }
  | {
      tag: 'switching'
      from: UpgradeSource
      to: UpgradeTarget
      /** What `to` delivered, held till `from`'s FIN. */
      held: ReceivedFrame[]
      sealedAt: number
      /** When `to` delivered the server's COMMITTED: null till then. */
      committedAt: number | null
      /** How long `from` may move nothing before the switch is given up. */
      patienceMs: number
      quietTimer: ReturnType<typeof setTimeout>
    }

/** The SSE→WS upgrade. It probes: a WebSocket opens beside the SSE wire, and PREPARE/READY stage it at the server for
 *  the session. It seals: the SSE wire's uplink ends with the BARRIER, and the WebSocket is the transport from then on.
 *  It switches: the SSE wire's frames go to their channels as they come, the WebSocket's wait for its FIN. Each step
 *  waits as many round trips as it takes (`patience`), and an attempt that fails is tried again later, later each time
 *  in a row. */
class Upgrade implements ProbeOwner {
  private readonly owner: UpgradeOwner
  /** Only while the connection is open: it goes with the open state it was in (see `stop`). */
  private state: UpgradeState = { tag: 'idle' }
  /** In ms, the round trip of the old wire as measured, and of the new one: 0 till its probe opened, a third of its
   *  open then, from READY on the PREPARE's. The steps wait on the larger, RFC 9000 §8.2.4's rule for two paths. */
  private oldRound = 0
  private newRound = 0
  /** The attempts that failed in a row. */
  private failures = 0
  /** While the wait after a failed attempt runs. */
  private retryTimer: ReturnType<typeof setTimeout> | null = null

  constructor({ owner }: UpgradeOptions) {
    this.owner = owner
  }

  /** No attempt is in flight, and no wait after a failed one runs. */
  get canStart(): boolean {
    return this.state.tag === 'idle' && this.retryTimer === null
  }

  /** From the seal to the old wire's FIN. */
  get switching(): boolean {
    return this.state.tag === 'switching'
  }

  /** Runs one attempt from `from`, whose round trip is `oldRound`, to `to`, `attempt` the number of its probe: it ends
   *  probing, or switching. */
  async start(from: UpgradeSource, to: UpgradeTarget, options: AttemptOptions): Promise<void> {
    assert(this.canStart)
    this.oldRound = options.oldRound
    this.newRound = 0
    const abort = new AbortController()
    const ready = createDeferred<ReadyPayload | null>()
    this.state = { tag: 'probing', abort, settleReady: ready.resolve, heartbeat: null }
    abort.signal.addEventListener('abort', () => ready.resolve(null), { once: true })
    let payload: ReadyPayload | null = null
    try {
      payload = await this.prepare(to, abort, ready.promise, options)
    } finally {
      // The attempt's one exit short of the seal: its probe goes with `to`, and the old wire was never touched.
      if (payload === null) {
        abort.abort()
        to.dispose()
        if (this.probes(abort)) this.fail()
      }
    }
    if (payload !== null) this.seal(from, to, options.attempt, payload)
  }

  /** How long a step of `n` round trips waits: three times as long, the loss margin of RFC 9000 §8.2.4, within
   *  `UPGRADE_PATIENCE_MIN_MS` and `UPGRADE_PATIENCE_MAX_MS`. */
  private patience(n: number): number {
    const round = Math.max(this.oldRound, this.newRound)
    return Math.min(UPGRADE_PATIENCE_MAX_MS, Math.max(UPGRADE_PATIENCE_MIN_MS, n * 3 * round))
  }

  /** Opens `to`'s probe, keeps it alive with bare PINGs, and exchanges PREPARE/READY on
   *  it: its READY, or null where the attempt ended first. */
  private async prepare(
    to: UpgradeTarget,
    abort: AbortController,
    ready: Promise<ReadyPayload | null>,
    { sessionId, attempt, pingInterval }: AttemptOptions,
  ): Promise<ReadyPayload | null> {
    // TCP, TLS and the HTTP upgrade: TLS 1.2 adds one.
    const openDeadline = setTimeout(() => abort.abort(), this.patience(4))
    const openStartedAt = performance.now()
    const probe = await to.probe(this, abort.signal, pingInterval)
    clearTimeout(openDeadline)
    if (probe === null || !this.probes(abort)) return null
    assert(this.state.tag === 'probing')
    this.newRound = (performance.now() - openStartedAt) / 3
    const heartbeat = new Heartbeat({
      intervalMs: pingInterval,
      // The probe is a WebSocket.
      pongTimeoutMs: pingDeadline(pingInterval, CHANNEL_TRANSPORT.WS),
      beat: () => {},
      send: () => probe.ping(),
      onDead: () => abort.abort(),
    })
    this.state.heartbeat = heartbeat
    heartbeat.start()
    const readyDeadline = setTimeout(() => abort.abort(), this.patience(1))
    const preparedAt = performance.now()
    probe.send(encode.prepare({ sessionId, attempt }))
    const payload = await ready
    clearTimeout(readyDeadline)
    heartbeat.stop()
    if (!this.probes(abort)) return null
    this.newRound = performance.now() - preparedAt
    return payload
  }

  /** The attempt under `abort` is the one probing. */
  private probes(abort: AbortController): boolean {
    return this.state.tag === 'probing' && this.state.abort === abort
  }

  /** In one step: the old wire's uplink ends with the BARRIER, and the probe is the transport.
   *  The channels out of credit ask on the probe, which holds a demand for bytes till the
   *  commit: the BARRIER's POST carries none. */
  private seal(from: UpgradeSource, to: UpgradeTarget, attempt: number, ready: ReadyPayload): void {
    to.adoptProbe(ready)
    from.link.demands.handOver(to.link.demands)
    from.seal(encode.barrier(attempt))
    const patienceMs = this.patience(1)
    this.state = {
      tag: 'switching',
      from,
      to,
      held: [],
      sealedAt: performance.now(),
      committedAt: null,
      patienceMs,
      quietTimer: setTimeout(() => this.onQuiet(), patienceMs),
    }
    this.owner.swap(to)
  }

  /** Whether the switch takes a frame `source` delivered: the new wire's COMMITTED, which its sender acted on already and
   *  which may come behind the FIN; one of the new wire's, held till the old wire's FIN; and that FIN, which ends the
   *  switch. The old wire's other frames go to their channels as they come: the server wrote them all before any of the
   *  new wire's. */
  takes(frame: ReceivedFrame, source: ClientChannelTransport): boolean {
    const u = this.state
    if (frame.tag === TAG.READY) {
      if (u.tag === 'switching' && source === u.to) u.committedAt = performance.now()
      return true
    }
    if (u.tag !== 'switching') return false
    if (source === u.to) {
      u.held.push(frame)
      return true
    }
    if (source !== u.from || frame.tag !== TAG.FIN) return false
    this.endSwitch(u)
    this.failures = 0
    this.owner.switched(u.held)
    return true
  }

  /** A wire closed: the old one, before its FIN, loses the switch. */
  onTransportClosed(transport: ClientChannelTransport): void {
    const u = this.state
    if (u.tag === 'switching' && transport === u.from) this.owner.lost()
  }

  /** The connection left its open state, or lost its wire: the attempt fails, or the switch, the old wire with it, and
   *  what the new wire delivered goes unread. */
  stop(): void {
    const u = this.state
    if (u.tag === 'probing') {
      u.abort.abort()
      this.fail()
    } else if (u.tag === 'switching') {
      this.endSwitch(u)
      this.fail()
    }
  }

  /** As `stop`, and no attempt is tried again: the connection closed. */
  dispose(): void {
    this.stop()
    if (this.retryTimer !== null) clearTimeout(this.retryTimer)
  }

  /** An attempt ended short of the old wire's FIN: the next may start once `patience(1)` doubled for each failure in a
   *  row went by, at most `UPGRADE_RETRY_MAX_MS`. */
  private fail(): void {
    this.state = { tag: 'idle' }
    this.failures++
    const wait = Math.min(this.patience(1) * 2 ** (this.failures - 1), UPGRADE_RETRY_MAX_MS)
    this.retryTimer = setTimeout(() => {
      this.retryTimer = null
      this.owner.maybeUpgrade()
    }, wait)
  }

  private endSwitch(u: Extract<UpgradeState, { tag: 'switching' }>): void {
    clearTimeout(u.quietTimer)
    this.state = { tag: 'idle' }
    u.from.detachHeartbeat()
    u.from.dispose()
  }

  onProbePong(): void {
    const u = this.state
    if (u.tag === 'probing') u.heartbeat?.noteReceived()
  }

  onProbeFrame(frame: ReceivedFrame): void {
    const u = this.state
    if (u.tag !== 'probing' || frame.tag !== TAG.READY || frame.payload === null) return
    u.settleReady(frame.payload)
  }

  onProbeClosed(): void {
    const u = this.state
    if (u.tag === 'probing') u.abort.abort()
  }

  private onQuiet(): void {
    const u = this.state
    assert(u.tag === 'switching')
    // The switch gives up once the old wire moved nothing for a full patience: its uplink, which carries the barrier,
    // till the COMMITTED; its downlink, which carries the FIN, from then.
    const movedAt =
      u.committedAt === null
        ? Math.max(u.sealedAt, u.from.uplinkActiveAt)
        : Math.max(u.committedAt, u.from.downlinkActiveAt)
    const quiet = performance.now() - movedAt
    if (quiet < u.patienceMs) {
      u.quietTimer = setTimeout(() => this.onQuiet(), u.patienceMs - quiet)
      return
    }
    this.owner.lost()
  }
}
