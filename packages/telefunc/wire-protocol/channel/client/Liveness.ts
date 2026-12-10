export { Liveness }
export type { LivenessOwner }

import type { ChannelTable } from './ChannelTable.js'
import type { ClientChannelTransport } from './ClientConnection.js'
import type { SendQueue } from './SendQueue.js'
import { CHANNEL_PING_INTERVAL_MIN_MS, CHANNEL_PING_INTERVAL_MS } from '../../constants.js'
import { encode, type PingEntry, type PongEntry } from '../../wire/frame.js'
import { pingDeadline } from '../../wire/pingDeadline.js'
import { Heartbeat } from './Heartbeat.js'
import { assert } from '../../../utils/assert.js'

/** The connection's wire lifecycle, which drops a wire whose PONG came late. */
interface LivenessOwner {
  onWireLate(transport: ClientChannelTransport): void
}

type LivenessOptions = {
  owner: LivenessOwner
  channels: ChannelTable
  sendQueue: SendQueue
}

/** The heartbeat on the connection's wire: each PING names the closed channels the server attached, and its PONG says
 *  how far the server has what they sent. */
class Liveness {
  private readonly owner: LivenessOwner
  private readonly channels: ChannelTable
  private readonly sendQueue: SendQueue
  private pingIntervalMs = CHANNEL_PING_INTERVAL_MS
  /** Which heartbeat was installed last: a provisional one runs before the first RECONCILED sets the interval. */
  private heartbeatKind: 'none' | 'provisional' | 'confirmed' = 'none'

  constructor({ owner, channels, sendQueue }: LivenessOptions) {
    this.owner = owner
    this.channels = channels
    this.sendQueue = sendQueue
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

  /** Does nothing when the wire already beats at `intervalMs`; replaces a provisional heartbeat. A PING goes at once
   *  only to name closed channels: the RECONCILED's attach grants already went. */
  install(transport: ClientChannelTransport, intervalMs: number): void {
    if (this.beats(transport, 'confirmed') && this.pingIntervalMs === intervalMs) return
    this.pingIntervalMs = intervalMs
    this.heartbeatKind = 'confirmed'
    this.replaceHeartbeat(transport, intervalMs).start()
    if (this.namesClosed()) transport.sendPing(this.buildPing())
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
      tick: () => this.tick(),
      send: () => transport.sendPing(this.buildPing()),
      onDead: () => this.owner.onWireLate(transport),
    })
    transport.attachHeartbeat(heartbeat)
    return heartbeat
  }

  /** How far the server has what the page sent on each channel named, or that it no longer holds it. */
  onPong(ended: PongEntry[]): void {
    for (const { ix, lastSeq } of ended) {
      const record = this.channels.get(ix)
      if (record === undefined || record.state.tag !== 'closed') continue
      if (lastSeq === null) this.sendQueue.release(record)
      else this.channels.serverHas(record, record.state, this.channels.sentThrough(ix, lastSeq))
    }
    // What the frames of one let go held back may go.
    this.sendQueue.sendRunnable()
  }

  /** A PING at once, outside the heartbeat, naming the closed channels: its PONG tells how far the server has them. */
  pingNow(transport: ClientChannelTransport): void {
    transport.sendPing(this.buildPing(), true)
  }

  /** Each open channel acknowledges what arrived since its last grant, which rides; a PING is owed while closed
   *  channels are to be named. */
  private tick(): boolean {
    for (const { channel, state } of this.channels.values())
      if (state.tag !== 'closed') channel._attach.receiveCredit.acknowledge()
    return this.namesClosed()
  }

  /** Whether a PING would name a closed channel the server attached, or let one go. */
  private namesClosed(): boolean {
    for (const { state } of this.channels.values()) if (state.tag === 'closed' && !state.initial) return true
    return false
  }

  /** Names each closed channel the server attached; one a PING named, with nothing to replay or send, is let go. */
  private buildPing(): Uint8Array<ArrayBuffer> {
    const ended: PingEntry[] = []
    let queued: Set<number> | undefined
    for (const record of this.channels.values()) {
      const { ix, state } = record
      if (state.tag !== 'closed' || state.initial) continue
      if (state.reported && record.replay.length === 0) {
        queued ??= this.sendQueue.queuedIxes()
        if (!queued.has(ix)) {
          this.sendQueue.release(record)
          continue
        }
      }
      this.channels.reported(state)
      ended.push({ ix, lastSeq: record.lastSeq })
    }
    return encode.ping(ended)
  }
}
