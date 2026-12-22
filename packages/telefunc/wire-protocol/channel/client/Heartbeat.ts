export { Heartbeat }

type HeartbeatOptions = {
  intervalMs: number
  pongTimeoutMs: number
  /** Runs at each check. */
  beat: () => void
  send: () => void
  onDead: () => void
}

/** One timer per wire, which checks it each interval: a wire that delivered nothing for the
 *  pong timeout is dead, and one that either sent nothing or received nothing for an interval
 *  gets a PING. Each transport owns one for its wire, and an upgrade's probe one of its own
 *  through PREPARE/READY. */
class Heartbeat {
  readonly intervalMs: number
  readonly pongTimeoutMs: number
  private readonly beat: () => void
  private readonly send: () => void
  private readonly onDead: () => void
  private timer: ReturnType<typeof setTimeout> | null = null
  /** When the wire last delivered a frame, or the heartbeat started. */
  private lastReceivedAt = 0
  /** When a message this side sent left on the wire, or the heartbeat started: the transport
   *  says (`noteSent`). */
  private lastSentAt = 0
  /** When the heartbeat last had a PING sent, which the transport may hold before it leaves:
   *  the next waits an interval from then. */
  private pingedAt = 0
  /** When the peer last said it took more of what was sent on the wire, or the heartbeat started. */
  private lastConfirmedAt = 0

  constructor({ intervalMs, pongTimeoutMs, beat, send, onDead }: HeartbeatOptions) {
    this.intervalMs = intervalMs
    this.pongTimeoutMs = pongTimeoutMs
    this.beat = beat
    this.send = send
    this.onDead = onDead
  }

  /** Its first check comes an interval later. */
  start(): void {
    if (this.timer) return
    const now = performance.now()
    this.lastReceivedAt = now
    this.lastSentAt = now
    this.pingedAt = now
    this.lastConfirmedAt = now
    this.arm(now + this.intervalMs)
  }

  noteReceived(at = performance.now()): void {
    this.lastReceivedAt = at
  }

  /** This side sent a message on the wire at `at`. */
  noteSent(at = performance.now()): void {
    this.lastSentAt = at
  }

  /** The peer said at `at` that it took more of what was sent on the wire. */
  noteConfirmed(at = performance.now()): void {
    this.lastConfirmedAt = at
  }

  /** How long the peer said it took nothing more of what was sent on the wire. */
  unconfirmedFor(): number {
    return performance.now() - this.lastConfirmedAt
  }

  /** How long the wire delivered nothing. A frame comes in pieces that each arrive within the deadline. */
  quietFor(): number {
    return performance.now() - this.lastReceivedAt
  }

  private arm(at: number): void {
    this.timer = setTimeout(this.check, Math.max(0, at - performance.now()))
  }

  /** A PONG waits behind what the server queued: the wire is dead once it delivered nothing for the deadline. */
  private readonly check = (): void => {
    const now = performance.now()
    if (now - this.lastReceivedAt >= this.pongTimeoutMs) {
      const timer = this.timer
      this.onDead()
      // The owner may leave the wire beating, e.g. while a RECONCILE deadline bounds it.
      if (this.timer !== timer) return
    }
    this.beat()
    const quietAt = Math.min(this.lastSentAt, this.lastReceivedAt)
    if (now - Math.max(quietAt, this.pingedAt) >= this.intervalMs) {
      this.pingedAt = now
      this.send()
    }
    // The PING's send may have stopped the heartbeat.
    if (this.timer === null) return
    const deadline = this.lastReceivedAt + this.pongTimeoutMs
    const nextPing = Math.max(quietAt, this.pingedAt) + this.intervalMs
    let wakeAt = nextPing
    // A deadline the owner let pass waits for the next PING, not a 0 ms loop.
    if (deadline > now) wakeAt = Math.min(deadline, nextPing)
    this.arm(wakeAt)
  }

  stop(): void {
    if (this.timer) clearTimeout(this.timer)
    this.timer = null
  }
}
