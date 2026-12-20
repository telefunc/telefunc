export { Heartbeat }

type HeartbeatOptions = {
  intervalMs: number
  pongTimeoutMs: number
  send: () => void
  onDead: () => void
}

/** Ping-then-pong-deadline loop. Each transport owns one for its wire; the upgrade probe
 *  flow constructs a transient instance for the probed wire until the swap commits. */
class Heartbeat {
  readonly intervalMs: number
  readonly pongTimeoutMs: number
  private readonly send: () => void
  private readonly onDead: () => void
  private pingTimer: ReturnType<typeof setInterval> | null = null
  private pongTimer: ReturnType<typeof setTimeout> | null = null
  /** When the wire last delivered a frame, or the heartbeat started or got a PONG. */
  private lastReceivedAt = 0
  /** When the peer last said it took more of what was sent on the wire, or the heartbeat started. */
  private lastConfirmedAt = 0

  constructor({ intervalMs, pongTimeoutMs, send, onDead }: HeartbeatOptions) {
    this.intervalMs = intervalMs
    this.pongTimeoutMs = pongTimeoutMs
    this.send = send
    this.onDead = onDead
  }

  /** `pingNow`: its first PING goes at once, rather than once its interval passed. */
  start(pingNow: boolean): void {
    if (this.pingTimer) return
    this.lastConfirmedAt = performance.now()
    if (pingNow) this.send()
    this.resetPong()
    this.pingTimer = setInterval(this.send, this.intervalMs)
  }

  resetPong(): void {
    this.lastReceivedAt = performance.now()
    this.armPongDeadline(this.pongTimeoutMs)
  }

  noteReceived(at = performance.now()): void {
    this.lastReceivedAt = at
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

  private armPongDeadline(ms: number): void {
    if (this.pongTimer) clearTimeout(this.pongTimer)
    this.pongTimer = setTimeout(this.onPongDeadline, ms)
  }

  /** A PONG waits behind what the server queued: the wire is dead once it delivered nothing for the deadline. */
  private readonly onPongDeadline = (): void => {
    const quiet = this.quietFor()
    if (quiet < this.pongTimeoutMs) this.armPongDeadline(this.pongTimeoutMs - quiet)
    else this.onDead()
  }

  stop(): void {
    if (this.pingTimer) {
      clearInterval(this.pingTimer)
      this.pingTimer = null
    }
    if (this.pongTimer) {
      clearTimeout(this.pongTimer)
      this.pongTimer = null
    }
  }
}
