export { Heartbeat }

type HeartbeatOptions = {
  intervalMs: number
  pongTimeoutMs: number
  /** Runs at each check: whether a PING is owed however busy the wire is. */
  tick: () => boolean
  send: () => void
  onDead: () => void
}

/** One timer per wire, which checks it each interval: a wire that delivered nothing for the pong timeout is dead, and
 *  one this side sent nothing on for an interval gets a PING. Each transport owns one for its wire; the upgrade probe
 *  flow constructs a transient instance for the probed wire until the swap commits. */
class Heartbeat {
  readonly intervalMs: number
  readonly pongTimeoutMs: number
  private readonly tick: () => boolean
  private readonly send: () => void
  private readonly onDead: () => void
  private timer: ReturnType<typeof setTimeout> | null = null
  /** When the wire last delivered a frame, or the heartbeat started. */
  private lastReceivedAt = 0
  /** When this side last sent a message on the wire, or the heartbeat started. */
  private lastSentAt = 0
  /** When the peer last said it took more of what was sent on the wire, or the heartbeat started. */
  private lastConfirmedAt = 0

  constructor({ intervalMs, pongTimeoutMs, tick, send, onDead }: HeartbeatOptions) {
    this.intervalMs = intervalMs
    this.pongTimeoutMs = pongTimeoutMs
    this.tick = tick
    this.send = send
    this.onDead = onDead
  }

  /** Its first check comes an interval later. */
  start(): void {
    if (this.timer) return
    const now = performance.now()
    this.lastReceivedAt = now
    this.lastSentAt = now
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
      this.timer = null
      return this.onDead()
    }
    if (this.tick() || now - this.lastSentAt >= this.intervalMs) {
      this.lastSentAt = now
      this.send()
    }
    // The PING's send may have stopped the heartbeat.
    if (this.timer === null) return
    this.arm(Math.min(this.lastReceivedAt + this.pongTimeoutMs, this.lastSentAt + this.intervalMs))
  }

  stop(): void {
    if (this.timer) clearTimeout(this.timer)
    this.timer = null
  }
}
