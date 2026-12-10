export { Liveness }
export type { LivenessOwner }

import type { ClientChannelTransport } from './ClientConnection.js'
import { CHANNEL_PING_INTERVAL_MIN_MS, CHANNEL_PING_INTERVAL_MS } from '../../constants.js'
import { pingDeadline } from '../../wire/pingDeadline.js'
import { Heartbeat } from './Heartbeat.js'
import { assert } from '../../../utils/assert.js'

/** The connection's wire lifecycle, which drops a wire whose PONG came late. */
interface LivenessOwner {
  onWireLate(transport: ClientChannelTransport): void
  /** Each check of the heartbeat, busy wire or not. */
  onBeat(): void
}

type LivenessOptions = { owner: LivenessOwner }

/** The heartbeat on the connection's wire: a PING after an interval of silence, a deadline for what the wire
 *  delivers. */
class Liveness {
  private readonly owner: LivenessOwner
  private pingIntervalMs = CHANNEL_PING_INTERVAL_MS
  /** Which heartbeat was installed last: a provisional one runs before the first RECONCILED sets the interval. */
  private heartbeatKind: 'none' | 'provisional' | 'confirmed' = 'none'

  constructor({ owner }: LivenessOptions) {
    this.owner = owner
  }

  /** The PING interval the last RECONCILED set. */
  get pingInterval(): number {
    return this.pingIntervalMs
  }

  /** From the RECONCILE on: a RECONCILED comes behind what the server sends as it attaches, however long that takes.
   *  `sessionId` is the server's from the last RECONCILED, null before the first. */
  beatFromReconcile(transport: ClientChannelTransport, sessionId: string | null): void {
    if (sessionId !== null) this.install(transport, this.pingIntervalMs)
    else this.installProvisional(transport)
  }

  /** Does nothing when the wire already beats at `intervalMs`; replaces a provisional heartbeat. */
  install(transport: ClientChannelTransport, intervalMs: number): void {
    if (this.beats(transport, 'confirmed') && this.pingIntervalMs === intervalMs) return
    this.pingIntervalMs = intervalMs
    this.heartbeatKind = 'confirmed'
    this.replaceHeartbeat(transport, intervalMs).start()
  }

  /** Before the first RECONCILED: beats at the shortest interval, its first PING one interval later. */
  private installProvisional(transport: ClientChannelTransport): void {
    // A wire's one RECONCILE before its first RECONCILED installs it, and a lost wire's heartbeat is detached.
    assert(!this.beats(transport, 'provisional'))
    this.heartbeatKind = 'provisional'
    this.replaceHeartbeat(transport, CHANNEL_PING_INTERVAL_MIN_MS).start()
  }

  private beats(transport: ClientChannelTransport, kind: 'provisional' | 'confirmed'): boolean {
    return transport.heartbeat !== null && this.heartbeatKind === kind
  }

  /** Hands the wire a heartbeat at `intervalMs` in place of the one it had, not started. */
  private replaceHeartbeat(transport: ClientChannelTransport, intervalMs: number): Heartbeat {
    transport.detachHeartbeat()
    const heartbeat = new Heartbeat({
      intervalMs,
      pongTimeoutMs: pingDeadline(intervalMs, transport.type),
      tick: () => this.owner.onBeat(),
      send: () => transport.sendPing(),
      onDead: () => this.owner.onWireLate(transport),
    })
    transport.attachHeartbeat(heartbeat)
    return heartbeat
  }
}
